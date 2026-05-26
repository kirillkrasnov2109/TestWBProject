package stoplist

import (
	"fmt"
	"sync"
	"testing"

	"github.com/kirillkrasnov2109/TestWBProject/internal/model"
)

// ── helpers ───────────────────────────────────────────────────────────────────

func exactRule(value string) model.StopListRule {
	return model.StopListRule{Value: value, Type: model.StopListRuleTypeExact}
}

func tokenRule(value string) model.StopListRule {
	return model.StopListRule{Value: value, Type: model.StopListRuleTypeToken}
}

func phraseRule(value string) model.StopListRule {
	return model.StopListRule{Value: value, Type: model.StopListRuleTypePhrase}
}

func regexRule(value string) model.StopListRule {
	return model.StopListRule{Value: value, Type: model.StopListRuleTypeRegex}
}

func reloadWith(rules ...model.StopListRule) *Matcher {
	m := NewMatcher()
	m.Reload(rules)
	return m
}

// ── exact match ───────────────────────────────────────────────────────────────

func TestMatcher_Exact_FullQuery(t *testing.T) {
	m := reloadWith(exactRule("iphone 15 pro"))
	if !m.Match("iphone 15 pro") {
		t.Error("exact rule must match the full query")
	}
}

func TestMatcher_Exact_NoMatchDifferentQuery(t *testing.T) {
	m := reloadWith(exactRule("iphone 15 pro"))
	if m.Match("iphone 15") {
		t.Error("exact rule must not match a different query")
	}
}

func TestMatcher_Exact_NoMatchPartialWord(t *testing.T) {
	m := reloadWith(exactRule("спам"))
	if m.Match("спамить") {
		t.Error("exact rule must not match a word that contains the value as prefix")
	}
}

func TestMatcher_Exact_CaseSensitive(t *testing.T) {
	// Normalisation happens before Match; the matcher receives lowercase input.
	m := reloadWith(exactRule("iphone"))
	if m.Match("IPhone") {
		t.Error("matcher operates on pre-normalised (lowercase) input")
	}
}

func TestMatcher_Exact_EmptyMatcherNeverMatches(t *testing.T) {
	m := NewMatcher()
	if m.Match("anything") {
		t.Error("empty matcher must not match")
	}
}

func TestMatcher_Exact_MultipleRules(t *testing.T) {
	m := reloadWith(exactRule("спам"), exactRule("реклама"), exactRule("казино"))
	for _, q := range []string{"спам", "реклама", "казино"} {
		if !m.Match(q) {
			t.Errorf("expected match for %q", q)
		}
	}
	if m.Match("другой запрос") {
		t.Error("non-rule query must not match")
	}
}

// ── token match ───────────────────────────────────────────────────────────────

func TestMatcher_Token_MiddleOfQuery(t *testing.T) {
	m := reloadWith(tokenRule("спам"))
	if !m.Match("купить спам онлайн") {
		t.Error("token must match when it appears as a word in the middle")
	}
}

func TestMatcher_Token_StartOfQuery(t *testing.T) {
	m := reloadWith(tokenRule("спам"))
	if !m.Match("спам сайт") {
		t.Error("token must match at the start of the query")
	}
}

func TestMatcher_Token_EndOfQuery(t *testing.T) {
	m := reloadWith(tokenRule("спам"))
	if !m.Match("купить спам") {
		t.Error("token must match at the end of the query")
	}
}

func TestMatcher_Token_SingleWordQuery(t *testing.T) {
	m := reloadWith(tokenRule("спам"))
	if !m.Match("спам") {
		t.Error("token must match a single-word query equal to the value")
	}
}

func TestMatcher_Token_NoMatchPartialWord(t *testing.T) {
	m := reloadWith(tokenRule("спам"))
	if m.Match("спамить") {
		t.Error("token must not match when the value is a prefix of another word")
	}
}

func TestMatcher_Token_NoMatchEmbedded(t *testing.T) {
	m := reloadWith(tokenRule("спам"))
	if m.Match("антиспам") {
		t.Error("token must not match when the value is embedded in another word")
	}
}

func TestMatcher_Token_MultiWord(t *testing.T) {
	// multi-word token value: must appear as a phrase token by token
	m := reloadWith(tokenRule("bad word"))
	// "bad word" is a two-token value; with the padded approach
	// " query " contains " bad word " only if they're adjacent
	if !m.Match("buy bad word now") {
		t.Error("multi-word token should be found as adjacent tokens")
	}
	if m.Match("bad other word") {
		t.Error("non-adjacent words must not match multi-word token")
	}
}

// ── phrase match ──────────────────────────────────────────────────────────────

func TestMatcher_Phrase_SubstringMatch(t *testing.T) {
	m := reloadWith(phraseRule("плохая фраза"))
	if !m.Match("купить плохая фраза") {
		t.Error("phrase must match as a substring")
	}
}

func TestMatcher_Phrase_AtStart(t *testing.T) {
	m := reloadWith(phraseRule("плохая фраза"))
	if !m.Match("плохая фраза онлайн") {
		t.Error("phrase must match at the start of the query")
	}
}

func TestMatcher_Phrase_FullMatch(t *testing.T) {
	m := reloadWith(phraseRule("плохая фраза"))
	if !m.Match("плохая фраза") {
		t.Error("phrase must match the full query")
	}
}

func TestMatcher_Phrase_NoMatchPartial(t *testing.T) {
	m := reloadWith(phraseRule("плохая фраза"))
	if m.Match("плохая") {
		t.Error("phrase partial match must not trigger")
	}
	if m.Match("фраза") {
		t.Error("phrase partial match must not trigger")
	}
}

func TestMatcher_Phrase_IsSubstring(t *testing.T) {
	// Unlike token, phrase matches inside a word too.
	m := reloadWith(phraseRule("spam"))
	if !m.Match("antispam") {
		t.Error("phrase match is a substring check, so it matches inside words")
	}
}

// ── regex match ───────────────────────────────────────────────────────────────

func TestMatcher_Regex_BasicMatch(t *testing.T) {
	m := reloadWith(regexRule(`iphone\s+\d+`))
	if !m.Match("iphone 15") {
		t.Error("regex must match")
	}
	if !m.Match("купить iphone 14 pro") {
		t.Error("regex must match substring")
	}
}

func TestMatcher_Regex_NoMatch(t *testing.T) {
	m := reloadWith(regexRule(`^spam$`))
	if m.Match("not spam here") {
		t.Error("anchored regex must not match when anchor fails")
	}
}

func TestMatcher_Regex_AnchoredFullMatch(t *testing.T) {
	m := reloadWith(regexRule(`^spam$`))
	if !m.Match("spam") {
		t.Error("anchored regex must match exact string")
	}
}

func TestMatcher_Regex_InvalidPatternSkipped(t *testing.T) {
	// An uncompilable pattern must not panic; it is simply skipped.
	m := NewMatcher()
	m.Reload([]model.StopListRule{
		{Value: `[unclosed`, Type: model.StopListRuleTypeRegex},
		exactRule("safe"),
	})
	if !m.Match("safe") {
		t.Error("other rules must still work when a regex fails to compile")
	}
	if m.Len() != 1 { // only the exact rule loaded
		t.Errorf("invalid regex should be skipped; Len = %d, want 1", m.Len())
	}
}

// ── mixed rule types ──────────────────────────────────────────────────────────

func TestMatcher_Mixed_AllTypesWork(t *testing.T) {
	m := reloadWith(
		exactRule("казино"),
		tokenRule("спам"),
		phraseRule("запрещённый контент"),
		regexRule(`^ставки.*`),
	)

	cases := []struct {
		query   string
		want    bool
		comment string
	}{
		{"казино", true, "exact"},
		{"онлайн казино бесплатно", false, "exact only matches full query"},
		{"купить спам", true, "token in query"},
		{"спамить", false, "token no partial match"},
		{"запрещённый контент на сайте", true, "phrase substring"},
		{"ставки онлайн", true, "regex at start"},
		{"сделать ставки", false, "regex anchored to start"},
		{"нормальный запрос", false, "no match"},
	}
	for _, tc := range cases {
		got := m.Match(tc.query)
		if got != tc.want {
			t.Errorf("[%s] Match(%q) = %v, want %v", tc.comment, tc.query, got, tc.want)
		}
	}
}

// ── Reload replaces rules atomically ─────────────────────────────────────────

func TestMatcher_Reload_ReplacesExistingRules(t *testing.T) {
	m := reloadWith(exactRule("old"))
	if !m.Match("old") {
		t.Fatal("precondition: 'old' must match")
	}

	m.Reload([]model.StopListRule{exactRule("new")})

	if m.Match("old") {
		t.Error("after Reload, 'old' must not match")
	}
	if !m.Match("new") {
		t.Error("after Reload, 'new' must match")
	}
}

func TestMatcher_Reload_EmptyRulesClearsCache(t *testing.T) {
	m := reloadWith(exactRule("спам"), tokenRule("реклама"))
	m.Reload(nil)
	if m.Match("спам") || m.Match("реклама") {
		t.Error("empty Reload must clear all rules")
	}
}

// ── Version increments on every Reload ───────────────────────────────────────

func TestMatcher_Version_IncreasesOnReload(t *testing.T) {
	m := NewMatcher()
	v0 := m.Version()
	m.Reload(nil)
	if m.Version() <= v0 {
		t.Error("version must increase after Reload")
	}
}

func TestMatcher_Version_EachReloadIncrements(t *testing.T) {
	m := NewMatcher()
	for i := 0; i < 5; i++ {
		prev := m.Version()
		m.Reload([]model.StopListRule{exactRule(fmt.Sprintf("rule-%d", i))})
		if m.Version() <= prev {
			t.Errorf("reload %d: version did not increase", i)
		}
	}
}

// ── Len ───────────────────────────────────────────────────────────────────────

func TestMatcher_Len_CountsAllTypes(t *testing.T) {
	m := reloadWith(
		exactRule("a"), exactRule("b"),
		tokenRule("c"),
		phraseRule("d e"),
	)
	if m.Len() != 4 {
		t.Errorf("Len = %d, want 4", m.Len())
	}
}

// ── Concurrent safety ─────────────────────────────────────────────────────────

func TestMatcher_ConcurrentReadWrite(t *testing.T) {
	m := reloadWith(exactRule("спам"), tokenRule("реклама"))

	var wg sync.WaitGroup
	for i := 0; i < 20; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			if i%2 == 0 {
				m.Match("спам")
			} else {
				m.Reload([]model.StopListRule{exactRule("reload")})
			}
		}(i)
	}
	wg.Wait() // must not panic or data-race
}
