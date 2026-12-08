package champ

import (
	"maps"
	"testing"
)

// FuzzTrie checks operation sequences and retained snapshots against maps:
// the trie after each step, a snapshot as it is dropped or at the end.
func FuzzTrie(f *testing.F) {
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
			for _, mask := range []uint64{^uint64(0), 255, 3, 0xf00000000000000f} {
				hash := func(k int) uint64 { return uint64(k) * 0x9e3779b97f4a7c15 & mask }
				root := &Node[int, int, struct{}]{}
				frozen := false
				want := map[int]int{}
				type snapshot struct {
					root *Node[int, int, struct{}]
					want map[int]int
				}
				var snaps []snapshot
				for i := 0; i+2 < len(data); i += 3 {
					op, k, v := data[i]%4, int(data[i+1]), int(data[i+2])
					old, had := want[k]
					switch op {
					case 0, 1:
						e := Entry[int, int, struct{}]{Hash: hash(k), Key: k, Val: v}
						var l Entry[int, int, struct{}]
						var ok bool
						if !cow && !frozen {
							l, ok = root.SetInPlace(e)
						} else {
							root, l, ok = root.Set(e)
						}
						if ok != had || ok && (l.Key != k || l.Val != old) {
							t.Fatalf("step %d set: old entry mismatch", i/3)
						}
						want[k] = v
					case 2:
						var l Entry[int, int, struct{}]
						var ok bool
						root, l, ok = root.Delete(hash(k), k)
						if ok != had || ok && (l.Key != k || l.Val != old) {
							t.Fatalf("step %d delete: old entry mismatch", i/3)
						}
						delete(want, k)
					case 3:
						snaps = append(snaps, snapshot{root, maps.Clone(want)})
						frozen = true
						if len(snaps) > 8 {
							check(t, snaps[0].root, snaps[0].want, hash)
							snaps = snaps[1:]
						}
					}
					check(t, root, want, hash)
				}
				for _, s := range snaps {
					check(t, s.root, s.want, hash)
				}
			}
		}
	})
}
