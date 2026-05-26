package classify

import (
	"strings"
	"time"

	"github.com/kirillkrasnov2109/TestWBProject/internal/model"
	"github.com/kirillkrasnov2109/TestWBProject/internal/normalize"
)

// Version is embedded in every SearchEventClassified.ClassifierVersion.
// Bump this when category rules or normalisation logic changes so that
// TrendSnapshots can be correlated with the classifier that built them.
const Version = "rule-based-v1"

// categoryRule maps a product category to the substrings that trigger it.
// Checked in declaration order; first match wins.
// Keys follow the "major.minor" taxonomy convention.
type categoryRule struct {
	category string
	keywords []string
}

var categoryRules = []categoryRule{
	{
		category: "electronics.smartphones",
		keywords: []string{"iphone", "айфон", "смартфон", "samsung galaxy", "galaxy s", "pixel"},
	},
	{
		category: "fashion.shoes",
		keywords: []string{"кроссовки", "кроссовок", "nike", "adidas", "reebok", "puma", "сникеры", "кеды"},
	},
}

// Classifier converts a SearchEventRaw into a SearchEventClassified.
// It is cheap to construct; share a single instance across all goroutines.
type Classifier struct {
	lemmatizer Lemmatizer
}

// New returns a Classifier with the identity (stub) lemmatizer.
// Pass a real Lemmatizer implementation to New once one is available.
func New() *Classifier {
	return &Classifier{lemmatizer: IdentityLemmatizer{}}
}

// NewWithLemmatizer returns a Classifier that uses the provided lemmatizer.
func NewWithLemmatizer(l Lemmatizer) *Classifier {
	return &Classifier{lemmatizer: l}
}

// Classify normalises the query, derives all computed fields, and returns a
// SearchEventClassified. Returns nil for empty or invalid queries.
func (c *Classifier) Classify(e model.SearchEventRaw) *model.SearchEventClassified {
	normalised := normalize.Query(e.Query)
	if normalised == "" {
		return nil
	}

	tokens := tokenize(normalised)
	lemmas := c.lemmatizer.Lemmatize(tokens)
	lemmaKey := strings.Join(lemmas, " ")

	now := time.Now()

	return &model.SearchEventClassified{
		EventID:           e.EventID,
		OccurredAt:        e.OccurredAt,
		ReceivedAt:        now,
		RawQuery:          e.Query,
		NormalizedQuery:   normalised,
		ExactKey:          normalised,
		LemmaKey:          lemmaKey,
		Lemmas:            lemmas,
		Category:          detectCategory(normalised),
		ClassifierVersion: Version,
		ActorKey:          e.ActorKey(),
		Source:            e.Source,
		Region:            e.Region,
		Locale:            e.Locale,
		ClassifiedAt:      now,
	}
}

// detectCategory returns the first matching category for the normalised query,
// or "unknown" if no rule matches.
func detectCategory(normalised string) string {
	for _, rule := range categoryRules {
		for _, kw := range rule.keywords {
			if strings.Contains(normalised, kw) {
				return rule.category
			}
		}
	}
	return "unknown"
}
