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

import "sort"

// MaxAttention is the most sites a WaveSummary names in Attention.
const MaxAttention = 5

// SiteState is one site of a wave and its state for the wave's selection.
type SiteState struct {
	Site string
	// Revision is the selection when the site deployed it, else the site's
	// newest revision ("" when it has none).
	Revision string
	// Bake of that deployment ("" unknown).
	Bake string
}

// WaveSummary is one (environment, wave) as Decide sees it, reduced to a size
// that does not grow with per-site detail. Counts describe the wave's current
// selection only: Succeeded+InProgress+Failed+Pending == len(Sites).
type WaveSummary struct {
	// Environment is the canonical tier.
	Environment string
	Wave        int32
	// Leader and SelectedRevision are the wave's leader and current selection,
	// by the same rules as Decide.
	Leader           string
	SelectedRevision string
	// Sites are the registered sites (Self included in its own wave), sorted.
	Sites []string
	// Deregistered are the deregistered sites last recorded in this wave, sorted.
	Deregistered []string
	// Succeeded: baked the selection Succeeded. Failed: Failed or Cancelled.
	// InProgress: Deploying or InProgress. Pending: everything else, including
	// no selection, not deployed yet, and unknown bake.
	Succeeded, InProgress, Failed, Pending int32
	// Attention names at most MaxAttention sites that are not Succeeded:
	// failed first, then in progress, then pending; by site within each.
	Attention []SiteState
}

// Summarize returns the waves of Self's environment and of its upstream, in
// tier order then wave order. Pure, like Decide, and built from the same
// fleet, so it cannot disagree with Decide about leaders, selections or bakes.
func Summarize(in Input) []WaveSummary {
	s := in.Self
	if Rank(s.Environment) < 0 {
		return nil
	}
	sm, selfRegistered := selfMember(in)
	fleets := []fleet{}
	if s.Upstream != "" && s.Upstream != s.Environment {
		fleets = append(fleets, newFleet(s.Upstream, in.Members, nil, false))
	}
	fleets = append(fleets, newFleet(s.Environment, in.Members, sm, selfRegistered))

	var out []WaveSummary
	for _, f := range fleets {
		ws := make([]int32, 0, len(f.byWave))
		for w := range f.byWave {
			ws = append(ws, w)
		}
		sort.Slice(ws, func(i, j int) bool { return ws[i] < ws[j] })
		for _, w := range ws {
			out = append(out, f.summary(w))
		}
	}
	return out
}

func (f fleet) summary(w int32) WaveSummary {
	st := f.state(w)
	sum := WaveSummary{Environment: canon(f.env), Wave: w, Leader: st.leader, SelectedRevision: st.selRev}
	var failed, inProgress, pending []SiteState
	for _, m := range f.byWave[w] {
		if m.Deregistered {
			sum.Deregistered = append(sum.Deregistered, m.Site)
		}
	}
	sort.Strings(sum.Deregistered)
	for _, m := range st.reg {
		sum.Sites = append(sum.Sites, m.Site)
		bake, _, ok := "", int64(0), false
		if st.selRev != "" {
			bake, _, ok = bakeOf(m, st.selRev)
		}
		switch {
		case ok && bake == BakeSucceeded:
			sum.Succeeded++
		case ok && (bake == BakeFailed || bake == BakeCancelled):
			sum.Failed++
			failed = append(failed, SiteState{Site: m.Site, Revision: st.selRev, Bake: bake})
		case ok && (bake == BakeDeploying || bake == BakeInProgress):
			sum.InProgress++
			inProgress = append(inProgress, SiteState{Site: m.Site, Revision: st.selRev, Bake: bake})
		default:
			sum.Pending++
			pending = append(pending, newestState(m))
		}
	}
	for _, l := range [][]SiteState{failed, inProgress, pending} {
		for _, ss := range l {
			if len(sum.Attention) < MaxAttention {
				sum.Attention = append(sum.Attention, ss)
			}
		}
	}
	return sum
}

// newestState is the site with its newest deployment's revision and bake.
func newestState(m Member) SiteState {
	ss := SiteState{Site: m.Site}
	var order int64
	found := false
	for _, d := range m.Deployments {
		if !found || d.Order > order {
			ss.Revision, ss.Bake, order, found = d.Revision, d.Bake, d.Order, true
		}
	}
	return ss
}
