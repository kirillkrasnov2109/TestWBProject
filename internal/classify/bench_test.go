package classify

import "testing"

var sink interface{}

func BenchmarkClassify_Short(b *testing.B) {
	c := New()
	e := rawEvent("iphone 15")
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		sink = c.Classify(e)
	}
}

func BenchmarkClassify_Long(b *testing.B) {
	c := New()
	e := rawEvent("кроссовки мужские nike air max 270 размер 42 белые купить")
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		sink = c.Classify(e)
	}
}

func BenchmarkClassify_Cyrillic(b *testing.B) {
	c := New()
	e := rawEvent("платье летнее женское короткое")
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		sink = c.Classify(e)
	}
}
