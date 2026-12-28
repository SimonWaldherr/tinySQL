// Shared body for dot, squared L2 and L1. The caller loads SI, DI and
// CX and defines one metric. X0 holds the result, X7 the L1 sign mask.
// Use unaligned loads for both inputs before packed arithmetic.
#ifdef DOT
#define PAIR MULPD X2, X1
#define SINGLE MULSD (DI), X1
#undef DOT
#endif
#ifdef L2
#define PAIR SUBPD X2, X1; MULPD X1, X1
#define SINGLE SUBSD (DI), X1; MULSD X1, X1
#undef L2
#endif
#ifdef L1
	PCMPEQL X7, X7
	PSRLQ $1, X7
#define PAIR SUBPD X2, X1; ANDPD X7, X1
#define SINGLE SUBSD (DI), X1; ANDPD X7, X1
#undef L1
#endif

// Four accumulators keep the adds independent across eight coordinates.
	XORPD X0, X0
	CMPPTR CX, $8
	JLT tail
	XORPD X3, X3
	XORPD X4, X4
	XORPD X5, X5

loop:
	MOVUPD (SI), X1
	MOVUPD (DI), X2
	PAIR
	ADDPD X1, X0
	MOVUPD 16(SI), X1
	MOVUPD 16(DI), X2
	PAIR
	ADDPD X1, X3
	MOVUPD 32(SI), X1
	MOVUPD 32(DI), X2
	PAIR
	ADDPD X1, X4
	MOVUPD 48(SI), X1
	MOVUPD 48(DI), X2
	PAIR
	ADDPD X1, X5
	ADDPTR $64, SI
	ADDPTR $64, DI
	SUBPTR $8, CX
	CMPPTR CX, $8
	JGE loop

	ADDPD X3, X0
	ADDPD X5, X4
	ADDPD X4, X0
	MOVAPD X0, X3
	UNPCKHPD X3, X3
	ADDSD X3, X0

tail:
	TESTPTR CX, CX
	JEQ done

tail_loop:
	MOVSD (SI), X1
	SINGLE
	ADDSD X1, X0
	ADDPTR $8, SI
	ADDPTR $8, DI
	DECPTR CX
	JNZ tail_loop

done:
#undef PAIR
#undef SINGLE
