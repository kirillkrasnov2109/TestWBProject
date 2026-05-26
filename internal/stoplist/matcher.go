package stoplist

import (
	"regexp"
	"strings"
	"sync"
	"sync/atomic"

	"github.com/kirillkrasnov2109/TestWBProject/internal/model"
)

// Matcher is the in-memory stop-list cache. It supports four rule types:
//
//   - exact  — O(1) hash-map lookup: normalized_query == value
//   - token  — value appears as a whole whitespace-delimited word in the query
//   - phrase — value appears as a contiguous substring of the query
//   - regex  — value is an RE2 expression that matches anywhere in the query
//
// Match is on the hot path: acquires only an RLock.
// Reload replaces all data structures atomically under a write lock.
type Matcher struct {
	mu      sync.RWMutex
	exact   map[string]struct{}
	tokens  []string         // whole-word token values
	phrases []string         // substring phrase values
	regexps []*regexp.Regexp // compiled regex patterns
	version atomic.Int64     // incremented on every Reload
}

func NewMatcher() *Matcher {
	return &Matcher{exact: make(map[string]struct{})}
}

// Match returns true if normalizedQuery should be excluded from trending.
// Safe for concurrent reads from multiple goroutines.
func (m *Matcher) Match(normalizedQuery string) bool {
	m.mu.RLock()
	defer m.mu.RUnlock()

	// exact: O(1)
	if _, ok := m.exact[normalizedQuery]; ok {
		return true
	}

	// token: pad with spaces so word-boundary logic is uniform for all
	// positions (start, middle, end, single-word).
	if len(m.tokens) > 0 {
		padded := " " + normalizedQuery + " "
		for _, tok := range m.tokens {
			if strings.Contains(padded, " "+tok+" ") {
				return true
			}
		}
	}

	// phrase: substring match
	for _, ph := range m.phrases {
		if strings.Contains(normalizedQuery, ph) {
			return true
		}
	}

	// regex: anchoring is the caller's responsibility (RE2 patterns)
	for _, re := range m.regexps {
		if re.MatchString(normalizedQuery) {
			return true
		}
	}

	return false
}

// Reload atomically replaces the entire rule set with the provided active
// rules and increments the version counter.
// Invalid regex patterns are skipped (they should have been rejected at
// Create time via model.StopListRule.Validate).
func (m *Matcher) Reload(rules []model.StopListRule) {
	newExact := make(map[string]struct{})
	var newTokens []string
	var newPhrases []string
	var newRegexps []*regexp.Regexp

	for _, r := range rules {
		switch r.Type {
		case model.StopListRuleTypeExact:
			newExact[r.Value] = struct{}{}
		case model.StopListRuleTypeToken:
			newTokens = append(newTokens, r.Value)
		case model.StopListRuleTypePhrase:
			newPhrases = append(newPhrases, r.Value)
		case model.StopListRuleTypeRegex:
			re, err := regexp.Compile(r.Value)
			if err != nil {
				continue // skip uncompilable patterns (shouldn't reach here after Validate)
			}
			newRegexps = append(newRegexps, re)
		}
	}

	m.mu.Lock()
	m.exact = newExact
	m.tokens = newTokens
	m.phrases = newPhrases
	m.regexps = newRegexps
	m.mu.Unlock()

	m.version.Add(1)
}

// Version returns the current monotonic mutation counter.
// Captured by the snapshot builder so each TrendSnapshot records the exact
// stop-list state used to filter it.
func (m *Matcher) Version() int64 {
	return m.version.Load()
}

// Len returns the total number of rules across all match types.
func (m *Matcher) Len() int {
	m.mu.RLock()
	n := len(m.exact) + len(m.tokens) + len(m.phrases) + len(m.regexps)
	m.mu.RUnlock()
	return n
}
