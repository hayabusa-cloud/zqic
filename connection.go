// ©Hayabusa Cloud Co., Ltd. 2026. All rights reserved.
// Use of this source code is governed by a MIT-style
// license that can be found in the LICENSE file.

package zqic

// MaxStreamsLimit is the upper bound for MAX_STREAMS values (2^60).
// RFC 9000 §4.6: endpoints MUST NOT exceed this limit.
const MaxStreamsLimit = 1 << 60
