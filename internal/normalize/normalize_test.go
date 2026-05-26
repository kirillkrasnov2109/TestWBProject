package normalize

import "testing"

func TestQuery_TrimSpaces(t *testing.T) {
	if got := Query("  hello  "); got != "hello" {
		t.Errorf("got %q", got)
	}
}

func TestQuery_CollapseInternalSpaces(t *testing.T) {
	if got := Query("iphone   15   pro"); got != "iphone 15 pro" {
		t.Errorf("got %q", got)
	}
}

func TestQuery_Lowercase(t *testing.T) {
	if got := Query("IPhone 15 PRO"); got != "iphone 15 pro" {
		t.Errorf("got %q", got)
	}
}

func TestQuery_CyrillicLowercase(t *testing.T) {
	if got := Query("КРОССОВКИ Nike"); got != "кроссовки nike" {
		t.Errorf("got %q", got)
	}
}

func TestQuery_YoToYe(t *testing.T) {
	cases := []struct{ in, want string }{
		{"ёжик", "ежик"},
		{"Ёлка", "елка"},
		{"ещё раз", "еще раз"},
		{"самолёт", "самолет"},
	}
	for _, tc := range cases {
		if got := Query(tc.in); got != tc.want {
			t.Errorf("Query(%q) = %q, want %q", tc.in, got, tc.want)
		}
	}
}

func TestQuery_Empty(t *testing.T) {
	for _, in := range []string{"", "   ", "\t\n"} {
		if got := Query(in); got != "" {
			t.Errorf("Query(%q) = %q, want empty", in, got)
		}
	}
}

func TestQuery_ControlCharsStripped(t *testing.T) {
	// embed a NUL, BEL, and DEL
	in := "hello\x00world\x07test\x7f"
	if got := Query(in); got != "helloworldtest" {
		t.Errorf("got %q", got)
	}
}

func TestQuery_MaxLen(t *testing.T) {
	long := string(make([]rune, 200))
	for i := range long {
		long = long[:i] + "a" + long[i+1:]
	}
	got := Query(long)
	if len([]rune(got)) > 128 {
		t.Errorf("rune length %d exceeds 128", len([]rune(got)))
	}
}

func TestQuery_UnicodeCombiningNFC(t *testing.T) {
	// e + combining acute (U+0301) should normalise to é under NFC
	decomposed := "café" // cafe + combining acute → café
	got := Query(decomposed)
	// After NFC and lowercasing the result should be a single composed rune
	if got != "café" {
		t.Errorf("NFC normalisation: got %q, want %q", got, "café")
	}
}

func TestQuery_TabAndNewlineCollapsedToSpace(t *testing.T) {
	if got := Query("a\tb\nc"); got != "a b c" {
		t.Errorf("got %q", got)
	}
}

func TestQuery_ExactKeyIdempotent(t *testing.T) {
	// Normalising an already-normalised string must be a no-op.
	in := "iphone 15 pro"
	if got := Query(in); got != in {
		t.Errorf("idempotent: got %q", got)
	}
}
