package kvs

import (
	"cmp"
	"maps"
	"testing"
)

// FuzzBTree checks operation sequences and retained snapshots against maps:
// the tree after each step, a snapshot as it is dropped or at the end.
func FuzzBTree(f *testing.F) {
	for _, seed := range [][]byte{{}, {0, 1, 2, 0, 1, 3, 1, 1, 0, 2, 0, 0}, make([]byte, 300)} {
		f.Add(seed)
	}
	// Grow through splits, freeze, replace, then delete to empty.
	var sequence []byte
	for _, op := range []byte{0, 3, 1, 2} {
		for k := range 256 {
			sequence = append(sequence, op, byte(k), byte(k+1))
		}
	}
	f.Add(sequence)
	f.Fuzz(func(t *testing.T, data []byte) {
		if len(data) > 3072 {
			data = data[:3072]
		}
		for _, cow := range []bool{false, true} {
			tr := btree[int, int]{cmp: cmp.Compare[int]}
			gen := uint64(1)
			want := map[int]int{}
			type snapshot struct {
				root *bnode[int, int]
				want map[int]int
			}
			var snaps []snapshot
			for i := 0; i+2 < len(data); i += 3 {
				op, k, v := data[i]%4, int(data[i+1]), int(data[i+2])
				old, had := want[k]
				if cow {
					gen++
				}
				switch op {
				case 0, 1:
					l, ok := tr.set(gen, leaf[int, int]{Key: k, Val: v})
					if ok != had || ok && (l.Key != k || l.Val != old) {
						t.Fatalf("step %d set: old entry mismatch", i/3)
					}
					want[k] = v
				case 2:
					l, ok := tr.del(gen, k)
					if ok != had || ok && (l.Key != k || l.Val != old) {
						t.Fatalf("step %d delete: old entry mismatch", i/3)
					}
					delete(want, k)
				case 3:
					snaps = append(snaps, snapshot{tr.root, maps.Clone(want)})
					gen++
					if len(snaps) > 8 {
						checkTree(t, snaps[0].root, len(snaps[0].want), snaps[0].want)
						snaps = snaps[1:]
					}
				}
				checkTree(t, tr.root, tr.size, want)
			}
			for _, s := range snaps {
				checkTree(t, s.root, len(s.want), s.want)
			}
		}
	})
}
