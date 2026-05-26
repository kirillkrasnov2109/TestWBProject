package classify

import "strings"

// Lemmatizer reduces query tokens to their base (lemma) form.
// The stub implementation returns tokens unchanged so the rest of the
// pipeline works end-to-end while a real morphological analyser is pending.
type Lemmatizer interface {
	Lemmatize(tokens []string) []string
}

// IdentityLemmatizer returns tokens unchanged. It is the default until a
// real lemmatizer (e.g. pymorphy2 via gRPC, or a native Go library) is wired in.
type IdentityLemmatizer struct{}

func (IdentityLemmatizer) Lemmatize(tokens []string) []string {
	if len(tokens) == 0 {
		return []string{}
	}
	out := make([]string, len(tokens))
	copy(out, tokens)
	return out
}

func tokenize(normalized string) []string {
	if normalized == "" {
		return []string{}
	}
	return strings.Fields(normalized)
}
