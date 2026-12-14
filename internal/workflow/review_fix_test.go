package workflow_test

import (
	"context"
	"testing"

	"github.com/4Nest/moviepilot-neo-go/internal/domain"
	"github.com/4Nest/moviepilot-neo-go/internal/workflow"
)

type contractInputMutatorAction struct {
	typeName string
	tag      string
}

func (a *contractInputMutatorAction) Type() string        { return a.typeName }
func (a *contractInputMutatorAction) Name() string        { return a.tag }
func (a *contractInputMutatorAction) Description() string { return "mutates contract-injected torrents and medias concurrently" }
func (a *contractInputMutatorAction) Contract() workflow.ActionContract {
	return workflow.ActionContract{
		Inputs: []workflow.ContractField{
			{Name: "torrents"},
			{Name: "medias"},
		},
	}
}
func (a *contractInputMutatorAction) DefaultData() map[string]any { return nil }
func (a *contractInputMutatorAction) Execute(_ context.Context, req workflow.ActionRequest) workflow.ActionResult {
	actCtx := req.Context
	if len(actCtx.Torrents) > 0 {
		if actCtx.Torrents[0].TorrentInfo != nil {
			actCtx.Torrents[0].TorrentInfo.Title = "mutated-" + a.tag
		}
		if actCtx.Torrents[0].MediaInfo != nil {
			if actCtx.Torrents[0].MediaInfo.Extra == nil {
				actCtx.Torrents[0].MediaInfo.Extra = map[string]any{}
			}
			actCtx.Torrents[0].MediaInfo.Extra["writer"] = a.tag
		}
		if actCtx.Torrents[0].MetaInfo != nil && len(actCtx.Torrents[0].MetaInfo.Negated.RawTerms) > 0 {
			actCtx.Torrents[0].MetaInfo.Negated.RawTerms[0] = "neg-" + a.tag
		}
	}
	if len(actCtx.Medias) > 0 {
		if actCtx.Medias[0].Extra == nil {
			actCtx.Medias[0].Extra = map[string]any{}
		}
		actCtx.Medias[0].Extra["branch"] = a.tag
		actCtx.Medias[0].Genres = append(actCtx.Medias[0].Genres, a.tag)
	}
	return workflow.ActionResult{
		Success: true,
		Context: actCtx,
		Outputs: map[string]any{a.tag: "ok"},
	}
}

func TestReviewFix_ParallelInputContractIsolation(t *testing.T) {
	reg := workflow.NewRegistry()
	reg.Register(&contractInputMutatorAction{typeName: "MutA", tag: "a"})
	reg.Register(&contractInputMutatorAction{typeName: "MutB", tag: "b"})
	reg.Register(&contractInputMutatorAction{typeName: "MutC", tag: "c"})
	reg.Register(&contractInputMutatorAction{typeName: "MutD", tag: "d"})
	eng := workflow.NewEngine(reg, nil)

	initCtx := workflow.NewActionContext()
	initCtx.Torrents = []workflow.TorrentContext{
		{
			TorrentInfo: &domain.TorrentInfo{Title: "Init.Title"},
			MediaInfo: &domain.MediaInfo{
				Title: "InitMedia",
				Extra: map[string]any{"seed": 1},
			},
			MetaInfo: &domain.ParsedMedia{
				Title: "InitParsed",
				Negated: domain.NegatedFeatures{
					RawTerms: []string{"no-dv"},
				},
			},
		},
	}
	initCtx.Medias = []domain.MediaInfo{
		{
			Title:  "SharedMovie",
			Genres: []string{"Sci-Fi"},
			Extra:  map[string]any{"init": true},
		},
	}

	wf := &workflow.Workflow{
		ID:      101,
		Name:    "ParallelContractInputsTest",
		Context: initCtx,
		Actions: []workflow.Action{
			{ID: "n1", Type: "MutA", Name: "A"},
			{ID: "n2", Type: "MutB", Name: "B"},
			{ID: "n3", Type: "MutC", Name: "C"},
			{ID: "n4", Type: "MutD", Name: "D"},
		},
	}

	res := eng.Execute(context.Background(), wf, false, nil)
	if !res.Success {
		t.Fatalf("expected parallel contract-input workflow to succeed, got err=%s (%v)", res.ErrMsg, res.Err)
	}
	// 原始输入上下文中的嵌套 map 和 Negated.RawTerms 不得被并行分支污染
	if got := initCtx.Torrents[0].MetaInfo.Negated.RawTerms[0]; got != "no-dv" {
		t.Fatalf("initCtx Negated.RawTerms mutated: got=%q want=%q", got, "no-dv")
	}
	if _, leaked := initCtx.Medias[0].Extra["branch"]; leaked {
		t.Fatalf("initCtx Medias[0].Extra leaked mutation from worker goroutine")
	}
}
