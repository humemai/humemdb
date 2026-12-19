/*
** HumemDB: a faster cksmCompute, with the same result (#713).
**
** The checksum of cksumvfs.c is two running sums, one step per 8 bytes:
**
**     s1 += x + s2;  s2 += y + s1;
**
** Each step needs the one before, so a page of 4088 bytes takes 511 steps in a chain, about
** half a microsecond, and every page that a reader takes from the file pays it. The step is linear
** in (s1, s2) modulo 2^32:  v' = M v + (x, x + y)  with M = [[1, 1], [1, 2]]. So four equal
** parts of a page can be summed from zero at the same time (four chains the processor runs side
** by side), and joined: the sum after a part is  M^q * (sum before) + (the part's own sum),
** where q is the number of steps in a part. The few steps that remain run in the chain as
** before. The arithmetic is wrapping u32, the same as the original, so the 8 bytes are equal for
** every input (tests/checksums.rs checks it against SQLite's definition on random pages of every size).
**
** Little-endian only (the original reads words in the machine's order and swaps for big-endian);
** other machines, and pages of fewer than 8 steps, call the original.
*/
static void cksmComputeUpstream(u8*, int, u8*);

typedef struct { u32 a, b, c, d; } HumemM2;  /* [[a, b], [c, d]] */

static HumemM2 humemM2Mul(HumemM2 x, HumemM2 y){
  HumemM2 r;
  r.a = x.a*y.a + x.b*y.c;  r.b = x.a*y.b + x.b*y.d;
  r.c = x.c*y.a + x.d*y.c;  r.d = x.c*y.b + x.d*y.d;
  return r;
}

static void cksmCompute(u8 *a, int nByte, u8 *aOut){
  u32 x = 1;
  int n = nByte/8;        /* steps */
  int q = n/4;            /* steps in each of four parts */
  if( 1 != *(u8*)&x || q<2 ){
    cksmComputeUpstream(a, nByte, aOut);
    return;
  }
  {
    const u32 *p0 = (const u32*)a;
    const u32 *p1 = p0 + 2*q, *p2 = p1 + 2*q, *p3 = p2 + 2*q;
    u32 a0 = 0, b0 = 0, a1 = 0, b1 = 0, a2 = 0, b2 = 0, a3 = 0, b3 = 0;
    u32 s1, s2;
    HumemM2 m = {1, 1, 1, 2}, pw = {1, 0, 0, 1};
    int i, e;
    for(i=0; i<2*q; i+=2){
      a0 += p0[i] + b0;  b0 += p0[i+1] + a0;
      a1 += p1[i] + b1;  b1 += p1[i+1] + a1;
      a2 += p2[i] + b2;  b2 += p2[i+1] + a2;
      a3 += p3[i] + b3;  b3 += p3[i+1] + a3;
    }
    for(e=q; e; e>>=1){                       /* pw = M^q */
      if( e&1 ) pw = humemM2Mul(pw, m);
      m = humemM2Mul(m, m);
    }
    s1 = a0;  s2 = b0;
    { u32 t = pw.a*s1 + pw.b*s2;  s2 = pw.c*s1 + pw.d*s2;  s1 = t + a1;  s2 += b1; }
    { u32 t = pw.a*s1 + pw.b*s2;  s2 = pw.c*s1 + pw.d*s2;  s1 = t + a2;  s2 += b2; }
    { u32 t = pw.a*s1 + pw.b*s2;  s2 = pw.c*s1 + pw.d*s2;  s1 = t + a3;  s2 += b3; }
    {
      const u32 *r = p3 + 2*q, *end = (const u32*)&a[nByte];
      while( r<end ){
        s1 += r[0] + s2;
        s2 += r[1] + s1;
        r += 2;
      }
    }
    memcpy(aOut, &s1, 4);
    memcpy(aOut+4, &s2, 4);
  }
}
