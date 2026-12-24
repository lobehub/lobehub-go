package store

import (
	"testing"

	"github.com/lobehub/lobehub-go/internal/js"
)

// What the engine goes on with is what the next turn reads from the database.
func TestKeptIsWhatTheDatabaseGivesBack(t *testing.T) {
	s := open(t)
	for _, raw := range []string{
		`{"text":"plain","list":[1,null,{"a":"b"}]}`,
		`{"text":"nul \u0000 here","list":["\u0000e9","x"]}`,
		`{"text":"half \ud83d","list":["\ude00 other half",{"deep":"\ud83d"}]}`,
		`{"text":"whole \ud83d\ude00"}`,
	} {
		value, err := js.Parse(raw)
		check(t, err)
		stored, err := cleanJSON([]byte(raw))
		check(t, err)
		same(t, string(js.Stringify(Kept(value, []byte(raw)))), s.read(t, `SELECT $1::jsonb`, string(stored)))
	}
}

func TestAnswersNobodyWroteToAreDropped(t *testing.T) {
	s := open(t)
	s.seed(t)
	turn := s.claim(t, 1)
	s.exec(t, `INSERT INTO messages (id, role, content, user_id, topic_id) VALUES ('host', 'assistant', '...', 'u', 'tpc'), ('own', 'assistant', '', 'u', 'tpc'), ('said', 'assistant', 'yes', 'u', 'tpc')`)
	for _, id := range []string{"host", "own", "said"} {
		check(t, s.DropAnswer(t.Context(), turn, id))
	}
	same(t, s.read(t, `SELECT jsonb_agg(id) FROM messages WHERE id IN ('host', 'own', 'said')`), `["said"]`)
}
