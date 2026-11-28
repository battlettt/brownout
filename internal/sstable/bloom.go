package sstable

// A bloom filter answers "is this key definitely not in the table?" so a Get
// for a missing key can skip reading a data block. 10 bits per key with 7
// probes gives about a 1% false-positive rate.
const (
	bitsPerKey = 10
	numProbes  = 7
)

// keyHash is 64-bit FNV-1a, written out so it does not allocate.
func keyHash(key []byte) uint64 {
	h := uint64(14695981039346656037)
	for _, c := range key {
		h ^= uint64(c)
		h *= 1099511628211
	}
	return h
}

func buildBloom(hashes []uint64) []byte {
	nbits := len(hashes) * bitsPerKey
	if nbits < 64 {
		nbits = 64
	}
	nbytes := (nbits + 7) / 8
	nbits = nbytes * 8
	bits := make([]byte, nbytes+1)
	bits[nbytes] = numProbes
	for _, h := range hashes {
		addToBloom(bits[:nbytes], uint64(nbits), h)
	}
	return bits
}

// Double hashing (Kirsch and Mitzenmacher): probe i is h1 + i*h2.
func addToBloom(bits []byte, nbits, h uint64) {
	h1, h2 := h&0xffffffff, h>>32|1
	for i := uint64(0); i < numProbes; i++ {
		b := (h1 + i*h2) % nbits
		bits[b/8] |= 1 << (b % 8)
	}
}

func bloomMayContain(filter []byte, h uint64) bool {
	if len(filter) < 2 {
		return true
	}
	bits := filter[:len(filter)-1]
	k := uint64(filter[len(filter)-1])
	nbits := uint64(len(bits)) * 8
	h1, h2 := h&0xffffffff, h>>32|1
	for i := uint64(0); i < k; i++ {
		b := (h1 + i*h2) % nbits
		if bits[b/8]&(1<<(b%8)) == 0 {
			return false
		}
	}
	return true
}
