/*
** HumemDB: checksums on the pages of a new file that reach it before page 1 (#836).
**
** cksumvfs.c learns that a file keeps checksums from byte 20 of page 1, and writes a page as it
** is until it has seen that page. A file that SQLite builds by itself, such as the output of
** `VACUUM INTO`, gets page 1 last when the page cache spills, so the pages that were spilled
** went to the file without their checksum, and every later read of them failed.
**
** So the write of a file that has no page 1 yet remembers the bytes it has written, and the
** write of page 1, when it says that the file keeps checksums, first puts the checksum on each
** page among them. Page 1 is written after that: a copy that is cut off in between has no
** header, so it is not a database, and never one that looks complete and is wrong.
**
** A file that already keeps checksums pays one test of a flag per write. A file that keeps none
** pays one read of 16 bytes for each open handle that writes it.
**
** build.rs puts this in front of SQLite's own cksmWrite, which it renames cksmWriteUpstream.
*/
#define HUMEM_HEADER_UNKNOWN 0   /* no page written by this handle yet */
#define HUMEM_HEADER_SEEN    1   /* page 1 is there: the flags of cksumvfs.c are right */
#define HUMEM_HEADER_NONE    2   /* a new file: [humemLo, humemHi) was written without page 1 */

/* The page that holds SQLite's lock bytes is never written, and may not be read on Windows */
#define HUMEM_LOCK_BYTE 0x40000000

static int cksmWriteUpstream(sqlite3_file*, const void*, int, sqlite_int64);

/* Put the checksum on each page of size nPage between humemLo and humemHi */
static int humemSumEarlierPages(CksmFile *p, int nPage){
  sqlite3_file *pFile = ORIGFILE(p);
  sqlite3_int64 iOfst;
  int rc = SQLITE_OK;
  u8 *a = sqlite3_malloc(nPage);
  if( a==0 ) return SQLITE_NOMEM;
  for(iOfst=p->humemLo; rc==SQLITE_OK && iOfst<p->humemHi; iOfst+=nPage){
    u8 cksum[8];
    if( iOfst<=HUMEM_LOCK_BYTE && HUMEM_LOCK_BYTE<iOfst+nPage ) continue;
    rc = pFile->pMethods->xRead(pFile, a, nPage, iOfst);
    if( rc==SQLITE_IOERR_SHORT_READ ){
      rc = SQLITE_OK;  /* the file was cut shorter since (a rollback): no page is left here */
      break;
    }
    if( rc!=SQLITE_OK ) break;
    cksmCompute(a, nPage-8, cksum);
    if( memcmp(a+nPage-8, cksum, 8)!=0 ){
      memcpy(a+nPage-8, cksum, 8);
      rc = pFile->pMethods->xWrite(pFile, a, nPage, iOfst);
    }
  }
  sqlite3_free(a);
  return rc;
}

static int cksmWrite(
  sqlite3_file *pFile,
  const void *zBuf,
  int iAmt,
  sqlite_int64 iOfst
){
  CksmFile *p = (CksmFile *)pFile;
  if( !p->computeCksm && iAmt>=512 ){
    if( iOfst==0 ){
      if( memcmp(zBuf,"SQLite format 3",16)==0 ){
        if( p->humemHeader==HUMEM_HEADER_NONE && ((const u8*)zBuf)[20]==8 ){
          int rc = humemSumEarlierPages(p, iAmt);
          if( rc!=SQLITE_OK ) return rc;
        }
        p->humemHeader = HUMEM_HEADER_SEEN;
      }
    }else if( p->humemHeader!=HUMEM_HEADER_SEEN ){
      if( p->humemHeader==HUMEM_HEADER_UNKNOWN ){
        u8 a[16];
        sqlite3_file *pSub = ORIGFILE(pFile);
        int rc = pSub->pMethods->xRead(pSub, a, sizeof(a), 0);
        if( rc!=SQLITE_OK && rc!=SQLITE_IOERR_SHORT_READ ) return rc;
        if( rc==SQLITE_OK && memcmp(a,"SQLite format 3",16)==0 ){
          p->humemHeader = HUMEM_HEADER_SEEN;
        }else{
          p->humemHeader = HUMEM_HEADER_NONE;
          p->humemLo = iOfst;
          p->humemHi = iOfst;
        }
      }
      if( p->humemHeader==HUMEM_HEADER_NONE ){
        if( iOfst<p->humemLo ) p->humemLo = iOfst;
        if( iOfst+iAmt>p->humemHi ) p->humemHi = iOfst+iAmt;
      }
    }
  }
  return cksmWriteUpstream(pFile, zBuf, iAmt, iOfst);
}
