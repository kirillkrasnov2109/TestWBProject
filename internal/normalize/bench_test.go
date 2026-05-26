package normalize

import "testing"

var sink string

func BenchmarkQuery_ASCII(b *testing.B) {
	in := "  IPhone 15 PRO Max  "
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		sink = Query(in)
	}
}

func BenchmarkQuery_Cyrillic(b *testing.B) {
	in := "  КРОССОВКИ Найк Мужские Размер 42  "
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		sink = Query(in)
	}
}

func BenchmarkQuery_AlreadyNormalized(b *testing.B) {
	in := "iphone 15 pro max"
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		sink = Query(in)
	}
}
