// Copyright 2026 The Agent Substrate Authors
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package storecontract

import (
	"encoding/base64"
	"flag"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"sort"
	"strings"
	"testing"
	"time"

	"github.com/google/go-cmp/cmp"
	"google.golang.org/protobuf/encoding/protowire"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/testing/protocmp"
	"google.golang.org/protobuf/types/known/timestamppb"

	"go.ate.dev/substrate/api/ateapi/v1"
	"go.ate.dev/substrate/cmd/ateapi/internal/defaults"
	"go.ate.dev/substrate/internal/resources"
)

var generateStoredBlobs = flag.String("generate-stored-blobs", "", "if set (e.g. v1.0 or v1.1), writes frozen base64 binary fixtures to testdata/stored_blobs/<version>.txt")

const storedBlobHeader = `# Copyright 2026 The Agent Substrate Authors
#
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
#     http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.
#
# Frozen binary protobuf payloads (base64). Do not modify after release.
`

type storedBlobCase struct {
	key    string
	newMsg func() proto.Message
	verify func(t *testing.T, msg proto.Message)
}

func fixedStoredTime() *timestamppb.Timestamp {
	return timestamppb.New(time.Date(2026, time.January, 15, 12, 0, 0, 0, time.UTC))
}

func v10StoredBlobFixtures() map[string]proto.Message {
	ts := fixedStoredTime()
	return map[string]proto.Message{
		"atespace": &ateapi.Atespace{
			Metadata: &ateapi.ResourceMetadata{
				Name:       "team-a",
				Uid:        "11111111-1111-4111-8111-111111111101",
				Version:    1,
				CreateTime: ts,
				UpdateTime: ts,
			},
		},
		// Intentionally omits snapshot_config and wakeup_probe defaults so
		// defaults.Apply backfill on dormant v1.0 rows stays covered.
		"actor_template": &ateapi.ActorTemplate{
			Metadata: &ateapi.ResourceMetadata{
				Atespace:   "team-a",
				Name:       "python-counter",
				Uid:        "11111111-1111-4111-8111-111111111102",
				Version:    1,
				CreateTime: ts,
				UpdateTime: ts,
			},
			Containers: []*ateapi.Container{{
				Name:  "main",
				Image: "example.com/app@sha256:0000000000000000000000000000000000000000000000000000000000000000",
				WakeupProbe: &ateapi.WakeupProbe{
					HttpGet: &ateapi.HttpGetAction{Port: 8080},
				},
			}},
		},
		"actor": &ateapi.Actor{
			Metadata: &ateapi.ResourceMetadata{
				Atespace:   "team-a",
				Name:       "worker-1",
				Uid:        "11111111-1111-4111-8111-111111111103",
				Version:    2,
				CreateTime: ts,
				UpdateTime: ts,
			},
			ActorTemplate: &ateapi.ObjectRef{Atespace: "team-a", Name: "python-counter"},
			Status: &ateapi.ActorStatus{
				State: ateapi.ActorState_ACTOR_STATE_SUSPENDED,
			},
		},
		// Intentionally omits ports on HTTP and HTTPS rules to verify
		// well-known port backfilling on read.
		"egress_policy": &ateapi.EgressPolicy{
			Metadata: &ateapi.ResourceMetadata{
				Atespace:   "team-a",
				Name:       resources.SingletonName,
				Uid:        "11111111-1111-4111-8111-111111111104",
				Version:    1,
				CreateTime: ts,
				UpdateTime: ts,
			},
			Rules: []*ateapi.EgressRule{
				{Http: &ateapi.HttpRule{Hostnames: []string{"api.example.com"}}},
				{Https: &ateapi.HttpsRule{Hostnames: []string{"secure.example.com"}}},
			},
		},
		"tag": &ateapi.Tag{
			Metadata: &ateapi.ResourceMetadata{
				Atespace:   "team-a",
				Name:       "golden-v1",
				Uid:        "11111111-1111-4111-8111-111111111105",
				Version:    1,
				CreateTime: ts,
				UpdateTime: ts,
			},
			Scope: ateapi.TagScope_TAG_SCOPE_ATESPACE,
			Status: &ateapi.TagStatus{
				ActorTemplateUid: "11111111-1111-4111-8111-111111111102",
				Snapshot: &ateapi.Snapshot{
					Generation: 1,
					Owner:      ateapi.SnapshotOwner_SNAPSHOT_OWNER_TAG,
					Fidelity:   ateapi.SnapshotFidelity_SNAPSHOT_FIDELITY_MEMORY,
					DurableSnapshot: &ateapi.SnapshotStorage{
						State: ateapi.SnapshotStorageState_SNAPSHOT_STORAGE_STATE_COMPLETED,
						Object: &ateapi.ObjectSnapshot{
							SnapshotUri: testTagSnapshotURI("gs://private", "team-a", "golden-v1"),
						},
					},
				},
			},
		},
		"worker": &ateapi.Worker{
			Metadata: &ateapi.ResourceMetadata{
				Name:       testWorkerName,
				Uid:        "11111111-1111-4111-8111-111111111106",
				Version:    1,
				CreateTime: ts,
				UpdateTime: ts,
			},
			WorkerNamespace: "default",
			WorkerPool:      "pool-1",
			WorkerPod:       "worker-pod-0",
			WorkerPodUid:    testWorkerPodUID,
			Status: &ateapi.WorkerStatus{
				Capacity: &ateapi.WorkerResources{CpuMillicores: 2000, MemoryBytes: 4 << 30},
			},
		},
		"access_policy_global": &ateapi.AccessPolicy{
			Metadata: &ateapi.ResourceMetadata{
				Name:       resources.SingletonName,
				Uid:        "11111111-1111-4111-8111-111111111107",
				Version:    1,
				CreateTime: ts,
				UpdateTime: ts,
			},
			Bindings: []*ateapi.Binding{
				{Role: "owner", Members: []string{"user:alice@example.com"}},
			},
		},
		"access_policy_atespace": &ateapi.AccessPolicy{
			Metadata: &ateapi.ResourceMetadata{
				Atespace:   "team-a",
				Name:       resources.SingletonName,
				Uid:        "11111111-1111-4111-8111-111111111108",
				Version:    1,
				CreateTime: ts,
				UpdateTime: ts,
			},
			Bindings: []*ateapi.Binding{
				{Role: "editor", Members: []string{"user:bob@example.com"}},
			},
		},
	}
}

func v11StoredBlobFixtures() map[string]proto.Message {
	ts := fixedStoredTime()
	return map[string]proto.Message{
		"csi_driver": &ateapi.CsiDriver{
			Metadata: &ateapi.ResourceMetadata{
				Name:       "csi-nfs",
				Uid:        "22222222-2222-4222-8222-222222222201",
				Version:    1,
				CreateTime: ts,
				UpdateTime: ts,
			},
			DriverName:         "nfs.csi.k8s.io",
			ControllerEndpoint: &ateapi.CsiDriverEndpoint{Host: "csi-nfs.svc", Port: 12345},
			Tls:                &ateapi.CsiDriverTlsConfig{ServerName: "csi-nfs.svc"},
		},
		"external_volume_class": &ateapi.ExternalVolumeClass{
			Metadata: &ateapi.ResourceMetadata{
				Name:       "nfs-default",
				Uid:        "22222222-2222-4222-8222-222222222202",
				Version:    1,
				CreateTime: ts,
				UpdateTime: ts,
			},
			Csi: &ateapi.CsiExternalVolumeClass{
				CsiDriver:  &ateapi.ObjectRef{Name: "csi-nfs"},
				Parameters: map[string]string{"server": "nfs.example.com", "share": "/exports"},
			},
		},
		"external_volume": &ateapi.ExternalVolume{
			Metadata: &ateapi.ResourceMetadata{
				Atespace:   "team-a",
				Name:       "shared-data",
				Uid:        "22222222-2222-4222-8222-222222222203",
				Version:    1,
				CreateTime: ts,
				UpdateTime: ts,
			},
			Status: &ateapi.ExternalVolumeStatus{
				Csi: &ateapi.CsiVolumeStatus{
					VolumeId:      "vol-123",
					DriverName:    "nfs.csi.k8s.io",
					VolumeContext: map[string]string{"ip": "10.0.0.2"},
				},
			},
		},
		"reference_policy": &ateapi.ReferencePolicy{
			Metadata: &ateapi.ResourceMetadata{
				Atespace:   "team-a",
				Name:       resources.SingletonName,
				Uid:        "22222222-2222-4222-8222-222222222204",
				Version:    1,
				CreateTime: ts,
				UpdateTime: ts,
			},
			Atespaces: []*ateapi.ObjectRef{{Name: "team-b"}},
		},
	}
}

func storedBlobCasesByVersion() map[string][]storedBlobCase {
	return map[string][]storedBlobCase{
		"v1.0": {
			{
				key:    "atespace",
				newMsg: func() proto.Message { return &ateapi.Atespace{} },
				verify: func(t *testing.T, msg proto.Message) {
					a := msg.(*ateapi.Atespace)
					if a.GetMetadata().GetName() != "team-a" || a.GetMetadata().GetVersion() != 1 {
						t.Errorf("unexpected atespace metadata: %v", a.GetMetadata())
					}
				},
			},
			{
				key:    "actor_template",
				newMsg: func() proto.Message { return &ateapi.ActorTemplate{} },
				verify: func(t *testing.T, msg proto.Message) {
					at := msg.(*ateapi.ActorTemplate)
					if got := at.GetSnapshotConfig().GetPreferredFidelity(); got != ateapi.SnapshotFidelity_SNAPSHOT_FIDELITY_MEMORY {
						t.Errorf("backfilled preferred_fidelity = %v, want MEMORY", got)
					}
					if got := at.GetSnapshotConfig().GetGoldenSnapshotConfig().GetMode(); got != ateapi.GoldenSnapshotMode_GOLDEN_SNAPSHOT_MODE_ENABLED {
						t.Errorf("backfilled golden_snapshot_config.mode = %v, want ENABLED", got)
					}
					probe := at.GetContainers()[0].GetWakeupProbe()
					if probe.GetTimeoutSeconds() != 30 || probe.GetHttpGet().GetPath() != "/" {
						t.Errorf("backfilled wakeup_probe = %v, want timeout=30 path=/", probe)
					}
				},
			},
			{
				key:    "actor",
				newMsg: func() proto.Message { return &ateapi.Actor{} },
				verify: func(t *testing.T, msg proto.Message) {
					a := msg.(*ateapi.Actor)
					if a.GetStatus().GetState() != ateapi.ActorState_ACTOR_STATE_SUSPENDED {
						t.Errorf("actor state = %v, want SUSPENDED", a.GetStatus().GetState())
					}
				},
			},
			{
				key:    "egress_policy",
				newMsg: func() proto.Message { return &ateapi.EgressPolicy{} },
				verify: func(t *testing.T, msg proto.Message) {
					ep := msg.(*ateapi.EgressPolicy)
					if got := ep.GetRules()[0].GetHttp().GetPorts().GetNumbers(); !slices.Equal(got, []int32{80}) {
						t.Errorf("backfilled http ports = %v, want [80]", got)
					}
					if got := ep.GetRules()[1].GetHttps().GetPorts().GetNumbers(); !slices.Equal(got, []int32{443}) {
						t.Errorf("backfilled https ports = %v, want [443]", got)
					}
				},
			},
			{
				key:    "tag",
				newMsg: func() proto.Message { return &ateapi.Tag{} },
				verify: func(t *testing.T, msg proto.Message) {
					tag := msg.(*ateapi.Tag)
					if tag.GetScope() != ateapi.TagScope_TAG_SCOPE_ATESPACE {
						t.Errorf("tag scope = %v, want TAG_SCOPE_ATESPACE", tag.GetScope())
					}
				},
			},
			{
				key:    "worker",
				newMsg: func() proto.Message { return &ateapi.Worker{} },
				verify: func(t *testing.T, msg proto.Message) {
					w := msg.(*ateapi.Worker)
					if w.GetWorkerPool() != "pool-1" {
						t.Errorf("worker pool = %q, want pool-1", w.GetWorkerPool())
					}
				},
			},
			{
				key:    "access_policy_global",
				newMsg: func() proto.Message { return &ateapi.AccessPolicy{} },
				verify: func(t *testing.T, msg proto.Message) {
					p := msg.(*ateapi.AccessPolicy)
					if len(p.GetBindings()) != 1 || p.GetBindings()[0].GetRole() != "owner" {
						t.Errorf("global access policy bindings = %v", p.GetBindings())
					}
				},
			},
			{
				key:    "access_policy_atespace",
				newMsg: func() proto.Message { return &ateapi.AccessPolicy{} },
				verify: func(t *testing.T, msg proto.Message) {
					p := msg.(*ateapi.AccessPolicy)
					if p.GetMetadata().GetAtespace() != "team-a" {
						t.Errorf("atespace access policy atespace = %q, want team-a", p.GetMetadata().GetAtespace())
					}
				},
			},
		},
		"v1.1": {
			{
				key:    "csi_driver",
				newMsg: func() proto.Message { return &ateapi.CsiDriver{} },
				verify: func(t *testing.T, msg proto.Message) {
					d := msg.(*ateapi.CsiDriver)
					if d.GetDriverName() != "nfs.csi.k8s.io" {
						t.Errorf("csi driver_name = %q, want nfs.csi.k8s.io", d.GetDriverName())
					}
				},
			},
			{
				key:    "external_volume_class",
				newMsg: func() proto.Message { return &ateapi.ExternalVolumeClass{} },
				verify: func(t *testing.T, msg proto.Message) {
					c := msg.(*ateapi.ExternalVolumeClass)
					if c.GetCsi().GetCsiDriver().GetName() != "csi-nfs" {
						t.Errorf("external volume class driver = %v", c.GetCsi())
					}
				},
			},
			{
				key:    "external_volume",
				newMsg: func() proto.Message { return &ateapi.ExternalVolume{} },
				verify: func(t *testing.T, msg proto.Message) {
					v := msg.(*ateapi.ExternalVolume)
					if v.GetStatus().GetCsi().GetVolumeId() != "vol-123" {
						t.Errorf("external volume status = %v", v.GetStatus())
					}
				},
			},
			{
				key:    "reference_policy",
				newMsg: func() proto.Message { return &ateapi.ReferencePolicy{} },
				verify: func(t *testing.T, msg proto.Message) {
					rp := msg.(*ateapi.ReferencePolicy)
					if len(rp.GetAtespaces()) != 1 || rp.GetAtespaces()[0].GetName() != "team-b" {
						t.Errorf("reference policy atespaces = %v", rp.GetAtespaces())
					}
				},
			},
		},
	}
}

func readStoredBlobFile(path string) (map[string][]byte, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	out := map[string][]byte{}
	for idx, rawLine := range strings.Split(string(data), "\n") {
		line := strings.TrimSpace(rawLine)
		if line == "" || strings.HasPrefix(line, "#") {
			continue
		}
		k, v, ok := strings.Cut(line, "=")
		if !ok {
			return nil, fmt.Errorf("%s:%d: expected key=base64", path, idx+1)
		}
		b, err := base64.StdEncoding.DecodeString(strings.TrimSpace(v))
		if err != nil {
			return nil, fmt.Errorf("%s:%d (%s): %w", path, idx+1, k, err)
		}
		out[strings.TrimSpace(k)] = b
	}
	return out, nil
}

func writeStoredBlobFile(path string, fixtures map[string]proto.Message) error {
	keys := make([]string, 0, len(fixtures))
	for k := range fixtures {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	var b strings.Builder
	b.WriteString(storedBlobHeader)
	for _, k := range keys {
		raw, err := proto.MarshalOptions{Deterministic: true}.Marshal(fixtures[k])
		if err != nil {
			return fmt.Errorf("marshal %s: %w", k, err)
		}
		fmt.Fprintf(&b, "%s=%s\n", k, base64.StdEncoding.EncodeToString(raw))
	}
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		return err
	}
	return os.WriteFile(path, []byte(b.String()), 0o644)
}

// TestStoredBlobBackwardCompatibility verifies that frozen binary protobuf
// payloads persisted by earlier minor releases decode cleanly with
// DiscardUnknown, receive backfilled defaults idempotently, and remain
// forward-skew resilient when unknown fields are appended on the wire.
func TestStoredBlobBackwardCompatibility(t *testing.T) {
	baseDir := filepath.Join("testdata", "stored_blobs")

	if *generateStoredBlobs != "" {
		var fixtures map[string]proto.Message
		switch *generateStoredBlobs {
		case "v1.0":
			fixtures = v10StoredBlobFixtures()
		case "v1.1":
			fixtures = v11StoredBlobFixtures()
		default:
			t.Fatalf("unknown -generate-stored-blobs version %q", *generateStoredBlobs)
		}
		outPath := filepath.Join(baseDir, *generateStoredBlobs+".txt")
		if err := writeStoredBlobFile(outPath, fixtures); err != nil {
			t.Fatalf("writing %s: %v", outPath, err)
		}
	}

	unmarshal := proto.UnmarshalOptions{DiscardUnknown: true}
	for version, cases := range storedBlobCasesByVersion() {
		t.Run(version, func(t *testing.T) {
			path := filepath.Join(baseDir, version+".txt")
			blobs, err := readStoredBlobFile(path)
			if err != nil {
				t.Fatalf("reading frozen corpus %s: %v", path, err)
			}
			for _, tc := range cases {
				t.Run(tc.key, func(t *testing.T) {
					raw, ok := blobs[tc.key]
					if !ok {
						t.Fatalf("missing frozen fixture %q in %s", tc.key, path)
					}
					msg := tc.newMsg()
					if err := unmarshal.Unmarshal(raw, msg); err != nil {
						t.Fatalf("unmarshaling %s/%s: %v", version, tc.key, err)
					}
					requireNoUnknownFields(t, "unmarshal("+version+"/"+tc.key+")", msg)

					defaults.Apply(msg)
					once := proto.Clone(msg)
					defaults.Apply(msg)
					if diff := cmp.Diff(once, msg, protocmp.Transform()); diff != "" {
						t.Fatalf("defaults.Apply is not idempotent for %s/%s (-once +twice):\n%s", version, tc.key, diff)
					}

					if tc.verify != nil {
						tc.verify(t, msg)
					}

					// Appending a synthetic future field must be pruned cleanly
					// without disturbing any field from the frozen release blob.
					withFuture := append(slices.Clone(raw), protowire.AppendTag(nil, 9999, protowire.VarintType)...)
					withFuture = protowire.AppendVarint(withFuture, 42)
					skewed := tc.newMsg()
					if err := unmarshal.Unmarshal(withFuture, skewed); err != nil {
						t.Fatalf("unmarshaling forward-skewed %s/%s: %v", version, tc.key, err)
					}
					requireNoUnknownFields(t, "unmarshalForwardSkew("+version+"/"+tc.key+")", skewed)
					defaults.Apply(skewed)
					if diff := cmp.Diff(msg, skewed, protocmp.Transform()); diff != "" {
						t.Fatalf("forward-skew pruning changed decoded resource for %s/%s (-want +got):\n%s", version, tc.key, diff)
					}
				})
			}
		})
	}
}
