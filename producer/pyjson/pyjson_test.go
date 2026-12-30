package pyjson

import (
	"math"
	"testing"
)

// Expected spellings are Python's own: json.dumps(v) for each value,
// generated once with CPython and pasted here.
var floatCases = []struct {
	in   float64
	want string
}{
	{0.0, "0.0"},
	{1.0, "1.0"},
	{-1.0, "-1.0"},
	{0.1, "0.1"},
	{0.5, "0.5"},
	{180.0, "180.0"},
	{0.0001, "0.0001"},
	{1e-05, "1e-05"},
	{9.9999e-05, "9.9999e-05"},
	{1000000000000000.0, "1000000000000000.0"},
	{1e+16, "1e+16"},
	{9999999999999998.0, "9999999999999998.0"},
	{1.5e+16, "1.5e+16"},
	{123456789012345.6, "123456789012345.6"},
	{1e+21, "1e+21"},
	{1e+22, "1e+22"},
	{1e-300, "1e-300"},
	{5e-324, "5e-324"},
	{2.2250738585072014e-308, "2.2250738585072014e-308"},
	{1.7976931348623157e+308, "1.7976931348623157e+308"},
	{42.35123825073242, "42.35123825073242"},
	{-71.06120300292969, "-71.06120300292969"},
	{0.30000000000000004, "0.30000000000000004"},
	{0.3333333333333333, "0.3333333333333333"},
	{9007199254740992.0, "9007199254740992.0"},
	{9007199254740994.0, "9007199254740994.0"},
	{1e+100, "1e+100"},
	{-1e-07, "-1e-07"},
	{0.10000000149011612, "0.10000000149011612"},
	{12.699999809265137, "12.699999809265137"},
}

func TestFloatsMatchPythonRepr(t *testing.T) {
	for _, c := range floatCases {
		if got := string(AppendFloat(nil, c.in)); got != c.want {
			t.Errorf("%v: want %s, got %s", c.in, c.want, got)
		}
	}
	// -0.0 cannot be written as a Go constant (constants have no negative zero)
	if got := string(AppendFloat(nil, math.Copysign(0, -1))); got != "-0.0" {
		t.Errorf("-0.0: want -0.0, got %s", got)
	}
	for in, want := range map[float64]string{math.NaN(): "NaN", math.Inf(1): "Infinity", math.Inf(-1): "-Infinity"} {
		if got := string(AppendFloat(nil, in)); got != want {
			t.Errorf("%v: want %s, got %s", in, want, got)
		}
	}
}

func TestStringsMatchPythonEnsureASCII(t *testing.T) {
	// json.dumps('Café — "x" \\ 🚇\t\x01\x7f<>&') in CPython:
	want := "\"Caf\\u00e9 \\u2014 \\\"x\\\" \\\\ \\ud83d\\ude87\\t\\u0001\\u007f<>&\""
	if got := string(Marshal("Café — \"x\" \\ 🚇\t\x01\x7f<>&")); got != want {
		t.Errorf("want %s, got %s", want, got)
	}
}
