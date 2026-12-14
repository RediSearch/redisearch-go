package redisearch

import (
	"fmt"
	"github.com/gomodule/redigo/redis"
	"github.com/stretchr/testify/assert"
	"reflect"
	"testing"
)

func TestAutocompleter_Serialize(t *testing.T) {
	fuzzy := DefaultSuggestOptions
	fuzzy.Fuzzy = true
	withscores := DefaultSuggestOptions
	withscores.WithScores = true
	withpayloads := DefaultSuggestOptions
	withpayloads.WithPayloads = true
	all := DefaultSuggestOptions
	all.Fuzzy = true
	all.WithScores = true
	all.WithPayloads = true

	type fields struct {
		name string
	}
	type args struct {
		prefix string
		opts   SuggestOptions
	}
	tests := []struct {
		name   string
		fields fields
		args   args
		want   redis.Args
		want1  int
	}{
		{"default options", fields{"key1"}, args{"ab", DefaultSuggestOptions}, redis.Args{"key1", "ab", "MAX", 5}, 1},
		{"FUZZY", fields{"key1"}, args{"ab", fuzzy}, redis.Args{"key1", "ab", "MAX", 5, "FUZZY"}, 1},
		{"WITHSCORES", fields{"key1"}, args{"ab", withscores}, redis.Args{"key1", "ab", "MAX", 5, "WITHSCORES"}, 2},
		{"WITHPAYLOADS", fields{"key1"}, args{"ab", withpayloads}, redis.Args{"key1", "ab", "MAX", 5, "WITHPAYLOADS"}, 2},
		{"all", fields{"key1"}, args{"ab", all}, redis.Args{"key1", "ab", "MAX", 5, "FUZZY", "WITHSCORES", "WITHPAYLOADS"}, 3},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			a := NewAutocompleterFromPool(nil, tt.fields.name)
			got, got1 := a.Serialize(tt.args.prefix, tt.args.opts)
			if !reflect.DeepEqual(got, tt.want) {
				t.Errorf("serialize() got = %v, want %v", got, tt.want)
			}
			if got1 != tt.want1 {
				t.Errorf("serialize() got1 = %v, want %v", got1, tt.want1)
			}
		})
	}
}

func TestProcessSugGetValsLayouts(t *testing.T) {
	tests := []struct {
		name         string
		vals         []string
		inc          int
		withScores   bool
		withPayloads bool
		want         []Suggestion
	}{
		{"terms only", []string{"foo", "bar"}, 1, false, false, []Suggestion{{Term: "foo"}, {Term: "bar"}}},
		{"terms and scores", []string{"foo", "1.5", "bar", "2"}, 2, true, false, []Suggestion{{Term: "foo", Score: 1.5}, {Term: "bar", Score: 2}}},
		{"terms and payloads", []string{"foo", "p1", "bar", "p2"}, 2, false, true, []Suggestion{{Term: "foo", Payload: "p1"}, {Term: "bar", Payload: "p2"}}},
		{"terms, scores and payloads", []string{"foo", "1.5", "p1", "bar", "2", "p2"}, 3, true, true, []Suggestion{{Term: "foo", Score: 1.5, Payload: "p1"}, {Term: "bar", Score: 2, Payload: "p2"}}},
		{"no values", nil, 1, true, true, []Suggestion{}},

		// Truncated tuples must be dropped, not panic.
		{"missing score", []string{"foo"}, 2, true, false, []Suggestion{}},
		{"missing payload", []string{"foo", "1.5"}, 3, true, true, []Suggestion{}},
		{"missing payload only", []string{"foo"}, 2, false, true, []Suggestion{}},
		{"truncated trailing tuple", []string{"foo", "1.5", "p1", "bar"}, 3, true, true, []Suggestion{{Term: "foo", Score: 1.5, Payload: "p1"}}},
		{"truncated trailing score", []string{"foo", "1.5", "bar"}, 2, true, false, []Suggestion{{Term: "foo", Score: 1.5}}},
		{"truncated trailing term", []string{"foo", "1.5", "p1", "bar", "2", "p2", "baz"}, 3, true, true, []Suggestion{{Term: "foo", Score: 1.5, Payload: "p1"}, {Term: "bar", Score: 2, Payload: "p2"}}},

		// Tuples that are not numeric where a score is expected are skipped.
		{"malformed score", []string{"foo", "abc", "bar", "2"}, 2, true, false, []Suggestion{{Term: "bar", Score: 2}}},

		// A tuple may be wider than the fields being decoded.
		{"scores from three-field tuples", []string{"foo", "1.5", "p1", "bar", "2", "p2"}, 3, true, false, []Suggestion{{Term: "foo", Score: 1.5}, {Term: "bar", Score: 2}}},

		// A field that does not fit in the tuple means the entry is malformed.
		{"score does not fit", []string{"foo", "bar"}, 1, true, false, []Suggestion{}},
		{"payload does not fit", []string{"foo", "bar"}, 1, false, true, []Suggestion{}},

		// A stride of zero or less would never advance.
		{"zero stride", []string{"foo", "1.5"}, 0, true, false, []Suggestion{}},
		{"negative stride", []string{"foo", "1.5"}, -2, true, false, []Suggestion{}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			var got []Suggestion
			assert.NotPanics(t, func() {
				got = ProcessSugGetVals(tt.vals, tt.inc, tt.withScores, tt.withPayloads)
			})
			assert.Equal(t, tt.want, got)
		})
	}
}

// Suggest has no options parameter: it returns terms with scores and never
// payloads, whatever DefaultSuggestOptions has been set to.
func TestSuggestLayoutMatchesRequest(t *testing.T) {
	orig := DefaultSuggestOptions
	defer func() { DefaultSuggestOptions = orig }()

	terms := make([]Suggestion, 10)
	for i := 0; i < 10; i++ {
		terms[i] = Suggestion{Term: fmt.Sprintf("foo %d", i),
			Score: 1.0, Payload: fmt.Sprintf("bar %d", i)}
	}

	tests := []struct {
		name string
		opts SuggestOptions
	}{
		{"default options", DefaultSuggestOptions},
		{"scores and payloads", SuggestOptions{Num: 5, WithScores: true, WithPayloads: true}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			DefaultSuggestOptions = tt.opts
			a := createAutocompleter("testing-suggest")
			defer a.Delete()
			a.Delete()
			assert.Nil(t, a.AddTerms(terms...))

			suggestions, err := a.Suggest("f", 10, false)
			assert.Nil(t, err)
			assert.Equal(t, 10, len(suggestions))
			for _, suggestion := range suggestions {
				assert.Contains(t, suggestion.Term, "foo")
				// The server stores scores in a reduced-precision format, so
				// only check that one came back.
				assert.NotZero(t, suggestion.Score)
				assert.Equal(t, "", suggestion.Payload)
			}
		})
	}
}

func TestSuggest(t *testing.T) {
	a := createAutocompleter("testing")

	// Add Terms to the Autocompleter
	terms := make([]Suggestion, 10)
	for i := 0; i < 10; i++ {
		terms[i] = Suggestion{Term: fmt.Sprintf("foo %d", i),
			Score: 1.0, Payload: fmt.Sprintf("bar %d", i), Incr: true}
	}
	err := a.AddTerms(terms...)
	assert.Nil(t, err)
	suglen, err := a.Length()
	assert.Nil(t, err)
	assert.Equal(t, int64(10), suglen)
	// Retrieve Terms From Autocompleter - Without Payloads / Scores
	suggestions, err := a.SuggestOpts("f", SuggestOptions{Num: 10})
	assert.Nil(t, err)
	assert.Equal(t, 10, len(suggestions))
	for _, suggestion := range suggestions {
		assert.Contains(t, suggestion.Term, "foo")
		assert.Equal(t, suggestion.Payload, "")
		assert.Zero(t, suggestion.Score)
	}

	// Retrieve Terms From Autocompleter - With Payloads & Scores
	suggestions, err = a.SuggestOpts("f", SuggestOptions{Num: 10, WithScores: true, WithPayloads: true})
	assert.Nil(t, err)
	assert.Equal(t, 10, len(suggestions))
	for _, suggestion := range suggestions {
		assert.Contains(t, suggestion.Term, "foo")
		assert.Contains(t, suggestion.Payload, "bar")
		assert.NotZero(t, suggestion.Score)
	}

	// Ensure score is incremented according to INCR
	oldScore := suggestions[0].Score

	err = a.AddTerms(terms...)
	suggestions, err = a.SuggestOpts("f", SuggestOptions{Num: 10, WithScores: true, WithPayloads: true})
	assert.Nil(t, err)
	for _, suggestion := range suggestions {
		assert.Greater(t, suggestion.Score, oldScore)
	}

	// Now, replace scores by disabling INCR
	for i := 0; i < len(terms); i++ {
		terms[i].Incr = false
	}

	err = a.AddTerms(terms...)
	suggestions, err = a.SuggestOpts("f", SuggestOptions{Num: 10, WithScores: true, WithPayloads: true})
	assert.Nil(t, err)
	for _, suggestion := range suggestions {
		assert.Equal(t, suggestion.Score, oldScore)
	}
}
