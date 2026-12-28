#include "textflag.h"

// Ordered 0 < x also handles NaNs and signed zeros. The comparisons
// produce all-ones masks, so AND with 1.0 gives the quantized value.
#define QUANTIZE2(off) \
	MOVUPD off(SI), X1; \
	XORPD X2, X2; \
	CMPPD X1, X2, $1; \
	ANDPD X0, X2; \
	MOVUPD X2, off(DI)

TEXT ·quantizeSSE2(SB), NOSPLIT, $0-48
	MOVQ dst_base+0(FP), DI
	MOVQ src_base+24(FP), SI
	MOVQ src_len+32(FP), CX
	MOVSD $1.0, X0
	UNPCKLPD X0, X0
loop:
	QUANTIZE2(0)
	QUANTIZE2(16)
	QUANTIZE2(32)
	QUANTIZE2(48)
	ADDQ $64, SI
	ADDQ $64, DI
	SUBQ $8, CX
	JNZ loop
	RET

TEXT ·quantizeAVX2(SB), NOSPLIT, $0-48
	MOVQ dst_base+0(FP), DI
	MOVQ src_base+24(FP), SI
	MOVQ src_len+32(FP), CX
	MOVSD $1.0, X1
	VBROADCASTSD X1, Y1
	VXORPD Y0, Y0, Y0
loop:
	VCMPPD $17, (SI), Y0, Y2
	VCMPPD $17, 32(SI), Y0, Y3
	VANDPD Y1, Y2, Y2
	VANDPD Y1, Y3, Y3
	VMOVUPD Y2, (DI)
	VMOVUPD Y3, 32(DI)
	ADDQ $64, SI
	ADDQ $64, DI
	SUBQ $8, CX
	JNZ loop
	VZEROUPPER
	RET

// XOR leaves -1 in each differing lane. Subtraction counts mismatches
// with two independent chains and no dependency on scalar POPCNT.
#define HAMMING2(off, acc) \
	MOVUPD off(SI), X2; \
	MOVUPD off(DI), X3; \
	XORPD X4, X4; \
	XORPD X5, X5; \
	CMPPD X2, X4, $1; \
	CMPPD X3, X5, $1; \
	PXOR X5, X4; \
	PSUBQ X4, acc

TEXT ·hammingSSE2(SB), NOSPLIT, $0-56
	MOVQ a_base+0(FP), SI
	MOVQ b_base+24(FP), DI
	MOVQ a_len+8(FP), CX
	PXOR X0, X0
	PXOR X1, X1
loop:
	HAMMING2(0, X0)
	HAMMING2(16, X1)
	HAMMING2(32, X0)
	HAMMING2(48, X1)
	ADDQ $64, SI
	ADDQ $64, DI
	SUBQ $8, CX
	JNZ loop
	PADDQ X1, X0
	MOVHLPS X0, X1
	PADDQ X1, X0
	MOVQ X0, ret+48(FP)
	RET

TEXT ·hammingAVX2(SB), NOSPLIT, $0-56
	MOVQ a_base+0(FP), SI
	MOVQ b_base+24(FP), DI
	MOVQ a_len+8(FP), CX
	VPXOR Y0, Y0, Y0
	VPXOR Y1, Y1, Y1
	VXORPD Y2, Y2, Y2
loop:
	VCMPPD $17, (SI), Y2, Y3
	VCMPPD $17, (DI), Y2, Y4
	VCMPPD $17, 32(SI), Y2, Y5
	VCMPPD $17, 32(DI), Y2, Y6
	VPXOR Y3, Y4, Y3
	VPXOR Y5, Y6, Y5
	VPSUBQ Y3, Y0, Y0
	VPSUBQ Y5, Y1, Y1
	ADDQ $64, SI
	ADDQ $64, DI
	SUBQ $8, CX
	JNZ loop
	VPADDQ Y1, Y0, Y0
	VEXTRACTI128 $1, Y0, X1
	VPADDQ X1, X0, X0
	VPSRLDQ $8, X0, X1
	VPADDQ X1, X0, X0
	VMOVQ X0, ret+48(FP)
	VZEROUPPER
	RET
