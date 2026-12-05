// ©Hayabusa Cloud Co., Ltd. 2026. All rights reserved.
// Use of this source code is governed by a MIT-style
// license that can be found in the LICENSE file.

package zqic

import "strings"

// RFC 7541 Appendix B gives canonical codes, ordered by symbol for each
// bit length. Symbol 256 is EOS. QPACK uses the same alphabet.
var huffmanLengths = [...]uint8{
	13, 23, 28, 28, 28, 28, 28, 28, 28, 24, 30, 28, 28, 30, 28, 28,
	28, 28, 28, 28, 28, 28, 30, 28, 28, 28, 28, 28, 28, 28, 28, 28,
	6, 10, 10, 12, 13, 6, 8, 11, 10, 10, 8, 11, 8, 6, 6, 6,
	5, 5, 5, 6, 6, 6, 6, 6, 6, 6, 7, 8, 15, 6, 12, 10,
	13, 6, 7, 7, 7, 7, 7, 7, 7, 7, 7, 7, 7, 7, 7, 7,
	7, 7, 7, 7, 7, 7, 7, 7, 8, 7, 8, 13, 19, 13, 14, 6,
	15, 5, 6, 5, 6, 5, 6, 6, 6, 5, 7, 7, 6, 6, 6, 5,
	6, 7, 6, 5, 5, 6, 7, 7, 7, 7, 7, 15, 11, 14, 13, 28,
	20, 22, 20, 20, 22, 22, 22, 23, 22, 23, 23, 23, 23, 23, 24, 23,
	24, 24, 22, 23, 24, 23, 23, 23, 23, 21, 22, 23, 22, 23, 23, 24,
	22, 21, 20, 22, 22, 23, 23, 21, 23, 22, 22, 24, 21, 22, 23, 23,
	21, 21, 22, 21, 23, 22, 23, 23, 20, 22, 22, 22, 23, 22, 22, 23,
	26, 26, 20, 19, 22, 23, 22, 25, 26, 26, 26, 27, 27, 26, 24, 25,
	19, 21, 26, 27, 27, 26, 27, 24, 21, 21, 26, 26, 28, 27, 27, 27,
	20, 24, 20, 21, 22, 21, 21, 23, 22, 22, 25, 25, 24, 24, 26, 23,
	26, 27, 26, 26, 27, 27, 27, 27, 27, 28, 27, 27, 27, 27, 27, 26,
	30,
}

type huffmanTable struct {
	first, count [31]uint32
	offset       [31]uint16
	symbols      [257]uint16
}

var qpackHuffman = func() (t huffmanTable) {
	for _, n := range huffmanLengths {
		t.count[n]++
	}
	for n := 1; n < len(t.first); n++ {
		t.first[n] = (t.first[n-1] + t.count[n-1]) << 1
		t.offset[n] = t.offset[n-1] + uint16(t.count[n-1])
	}
	next := t.offset
	for symbol, n := range huffmanLengths {
		t.symbols[next[n]] = uint16(symbol)
		next[n]++
	}
	return t
}()

func decodeHuffmanString(src []byte) (string, error) {
	var out strings.Builder
	out.Grow(len(src))
	err := walkHuffman(src, func(b byte) { out.WriteByte(b) })
	if err != nil {
		return "", err
	}
	return out.String(), nil
}

func walkHuffman(src []byte, emit func(byte)) error {
	var code uint32
	bits := 0
	for _, b := range src {
		for shift := 7; shift >= 0; shift-- {
			code = code<<1 | uint32(b>>shift&1)
			bits++
			i := code - qpackHuffman.first[bits]
			if i >= qpackHuffman.count[bits] {
				continue
			}
			sym := qpackHuffman.symbols[int(qpackHuffman.offset[bits])+int(i)]
			if sym == 256 {
				return ErrFrameEncoding
			}
			emit(byte(sym))
			code, bits = 0, 0
		}
	}
	if bits > 7 || code != 1<<bits-1 {
		return ErrFrameEncoding
	}
	return nil
}
