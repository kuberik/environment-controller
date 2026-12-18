/*
Copyright 2026.

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

    http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
*/

package wave

import (
	"fmt"
	"reflect"
	"testing"
)

func TestSummarize(t *testing.T) {
	ok, fail, run := BakeSucceeded, BakeFailed, BakeInProgress
	in := Input{
		Self: Self{Environment: "prod", Site: "e", Wave: 2, Upstream: "staging"},
		Members: []Member{
			m("staging", "s1", 1, d(B, 1, ok, true)),
			m("staging", "s2", 1, d(B, 2, ok, false)),
			// wave 1 selected B: a baked it, b failed, c baked B then moved on
			// to C (Decide counts it done), d never deployed B.
			m("prod", "a", 1, d(B, 10, ok, true)),
			m("prod", "b", 1, d(B, 11, fail, false)),
			m("prod", "c", 1, d(B, 12, ok, false), d(C, 20, run, false)),
			m("prod", "d", 1, d(A, 5, ok, false)),
			dereg(m("prod", "z", 1, d(A, 3, ok, false))),
			// wave 2: e is Self (not yet in the backend), f is baking.
			m("prod", "f", 2, d(A, 6, run, true)),
		},
	}
	got := Summarize(in)
	want := []WaveSummary{
		{Environment: "staging", Wave: 1, Leader: "s1", SelectedRevision: B,
			Sites: []string{"s1", "s2"}, Succeeded: 2},
		{Environment: "prod", Wave: 1, Leader: "a", SelectedRevision: B,
			Sites: []string{"a", "b", "c", "d"}, Deregistered: []string{"z"},
			Succeeded: 2, Failed: 1, Pending: 1,
			Attention: []SiteState{{Site: "b", Revision: B, Bake: fail}, {Site: "d", Revision: A, Bake: ok}}},
		{Environment: "prod", Wave: 2, Leader: "f", SelectedRevision: A,
			Sites: []string{"e", "f"}, InProgress: 1, Pending: 1,
			Attention: []SiteState{{Site: "f", Revision: A, Bake: run}, {Site: "e"}}},
	}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("Summarize:\n got %+v\nwant %+v", got, want)
	}

	// The summary agrees with Decide on Self's wave.
	dec := Decide(in)
	if s := got[2]; s.Leader != dec.Leader || s.SelectedRevision != dec.SelectedRevision {
		t.Fatalf("summary leader/selection %s/%s, Decide %s/%s", s.Leader, s.SelectedRevision, dec.Leader, dec.SelectedRevision)
	}
}

func TestSummarizeCapsAttentionAndCountsAll(t *testing.T) {
	members := []Member{m("prod", "a", 1, d(A, 1, BakeSucceeded, true))}
	for i := 0; i < 20; i++ {
		members = append(members, m("prod", fmt.Sprintf("s%02d", i), 1, d(A, int64(10+i), BakeFailed, false)))
	}
	got := Summarize(Input{Self: Self{Environment: "prod", Site: "a", Wave: 1}, Members: members})
	if len(got) != 1 {
		t.Fatalf("got %d waves", len(got))
	}
	s := got[0]
	if len(s.Sites) != 21 || s.Succeeded != 1 || s.Failed != 20 || len(s.Attention) != MaxAttention {
		t.Fatalf("got sites=%d succeeded=%d failed=%d attention=%d", len(s.Sites), s.Succeeded, s.Failed, len(s.Attention))
	}
	if s.Attention[0].Site != "s00" || s.Attention[4].Site != "s04" {
		t.Fatalf("attention order %+v", s.Attention)
	}
}

func TestSummarizeUnknownTier(t *testing.T) {
	if got := Summarize(Input{Self: Self{Environment: "nope", Site: "a", Wave: 1}}); got != nil {
		t.Fatalf("got %+v, want nil", got)
	}
}
