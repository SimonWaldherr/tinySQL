//go:build 386 && 386.sse2

#include "textflag.h"
#include "vector_sse2.h"

TEXT ·vectorDotSSE2(SB), NOSPLIT, $0-32
	MOVL a_base+0(FP), SI
	MOVL a_len+4(FP), CX
	MOVL b_base+12(FP), DI
#define DOT
#include "vector_reduce_sse2.h"
	MOVSD X0, ret+24(FP)
	RET

TEXT ·vectorL2SquaredSSE2(SB), NOSPLIT, $0-32
	MOVL a_base+0(FP), SI
	MOVL a_len+4(FP), CX
	MOVL b_base+12(FP), DI
#define L2
#include "vector_reduce_sse2.h"
	MOVSD X0, ret+24(FP)
	RET

TEXT ·vectorL1SSE2(SB), NOSPLIT, $0-32
	MOVL a_base+0(FP), SI
	MOVL a_len+4(FP), CX
	MOVL b_base+12(FP), DI
#define L1
#include "vector_reduce_sse2.h"
	MOVSD X0, ret+24(FP)
	RET

TEXT ·decodePackedSSE2(SB), NOSPLIT, $0-28
	MOVL dst_base+0(FP), DI
	MOVL dst_len+4(FP), CX
	MOVL data_base+12(FP), SI
	DECODE_BLOCKS
	MOVL AX, ret+24(FP)
	RET

TEXT ·vectorAccumulateSSE2(SB), NOSPLIT, $0-24
	MOVL dst_base+0(FP), DI
	MOVL dst_len+4(FP), CX
	MOVL src_base+12(FP), SI
	ACCUMULATE_BLOCKS
	RET
