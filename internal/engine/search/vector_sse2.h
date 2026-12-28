// Both x86 targets use SI for the source, DI for the destination and CX
// for the number of coordinates. Keep to the eight XMM registers on 386.
#ifdef GOARCH_386
#define CMPPTR CMPL
#define TESTPTR TESTL
#define DECPTR DECL
#define ADDPTR ADDL
#define SUBPTR SUBL
#else
#define CMPPTR CMPQ
#define TESTPTR TESTQ
#define DECPTR DECQ
#define ADDPTR ADDQ
#define SUBPTR SUBQ
#endif

// Widen four unaligned float32 values and check their original exponent
// fields with integer operations, including for signaling NaNs.
#define DECODE4(in, out) \
	MOVUPS in(SI), X0; \
	CVTPS2PD X0, X1; \
	MOVHLPS X0, X2; \
	CVTPS2PD X2, X2; \
	PAND X7, X0; \
	PCMPEQL X7, X0; \
	POR X0, X6; \
	MOVUPD X1, out(DI); \
	MOVUPD X2, out+16(DI)

#define DECODE_BLOCKS \
	PCMPEQL X7, X7; \
	PSLLL $24, X7; \
	PSRLL $1, X7; \
	PXOR X6, X6; \
decode_loop: \
	DECODE4(0, 0); \
	DECODE4(16, 32); \
	DECODE4(32, 64); \
	DECODE4(48, 96); \
	ADDPTR $64, SI; \
	ADDPTR $128, DI; \
	SUBPTR $16, CX; \
	JNZ decode_loop; \
	PMOVMSKB X6, AX

#define ACCUMULATE2(off) \
	MOVUPD off(DI), X0; \
	MOVUPD off(SI), X1; \
	ADDPD X1, X0; \
	MOVUPD X0, off(DI)

#define ACCUMULATE_BLOCKS \
accumulate_loop: \
	ACCUMULATE2(0); \
	ACCUMULATE2(16); \
	ACCUMULATE2(32); \
	ACCUMULATE2(48); \
	ADDPTR $64, SI; \
	ADDPTR $64, DI; \
	SUBPTR $8, CX; \
	JNZ accumulate_loop
