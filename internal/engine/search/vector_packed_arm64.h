// Widen the 16 float32 values in V0..V3 to V4..V11. Preserve the
// input registers so the decoder can check their exponents in parallel.
#define WIDEN_PACKED_16 \
	VFCVTL V0.S2, V4.D2; \
	VFCVTL2 V0.S4, V5.D2; \
	VFCVTL V1.S2, V6.D2; \
	VFCVTL2 V1.S4, V7.D2; \
	VFCVTL V2.S2, V8.D2; \
	VFCVTL2 V2.S4, V9.D2; \
	VFCVTL V3.S2, V10.D2; \
	VFCVTL2 V3.S4, V11.D2
