// Analyze one trusted local Zstandard frame (no dictionary). No input bytes leave the call.
// RFC 8878 sections 3.1.1.3, 3.1.1.5 and 4.1; use the pinned library's FSE count reader.
#define ZSTD_STATIC_LINKING_ONLY
#include <zstd.h>
#include <algorithm>
#include <cstdint>
#include <cstring>

extern "C" size_t FSE_readNCount(short*, unsigned*, unsigned*, const void*, size_t);
using U = uint64_t;
using Byte = unsigned char;
#define REQUIRE(ok) do { if (!(ok)) throw __LINE__; } while(false)

struct Bits {
    const Byte *data;
    int end;
    Bits(const Byte *p, const Byte *q): data(p), end(int(q-p)*8) {
        REQUIRE(q>p && q[-1]);
        do { --end; } while (!((data[end/8]>>(end%8))&1));
    }
    unsigned get(unsigned k) {
        if (!k) return 0;
        REQUIRE(k<=31 && int(k)<=end);
        const int hi=(end+7)/8;
        end-=k;
        U v=0;
        for(int i=hi-1;i>=end/8;--i) v=(v<<8)|data[i];
        return (v>>(end%8))&((U(1)<<k)-1);
    }
};

struct Table {
    struct Row { unsigned sym,nb,base; };
    Row rows[512]{};
    bool valid=false;
    unsigned log=0;
    void load(int kind, int mode, const Byte *&p, const Byte *end) {
        unsigned last=kind==0?35:kind==1?31:52;
        if(mode==3) { REQUIRE(valid); return; }
        valid=true;
        short counts[53]{};
        if(mode==1) {
            REQUIRE(p<end && *p<=last);
            rows[0]={*p++,0,0};
            log=0;
            return;
        }
        if(mode==2) {
            REQUIRE(p<end);
            size_t used=FSE_readNCount(counts,&last,&log,p,end-p);
            REQUIRE(!ZSTD_isError(used) && used<=size_t(end-p) && log>=5 && log<=(kind==1?8:9));
            p+=used;
        } else {
            log=kind==1?5:6;
            if(kind==1) last=28;
            for(unsigned s=0;s<=last;s++) {
                if(kind==0) counts[s]=s==0?4:s==1||s==25?3:s>=32?-1:(s>=13&&s<=15)||s>=27?1:2;
                if(kind==1) counts[s]=s>=24?-1:(s>=6&&s<=8)?2:1;
                if(kind==2) counts[s]=s>=46?-1:s==1?4:s==2?3:(s>=3&&s<=8)?2:1;
            }
        }
        const unsigned size=1u<<log, step=size/2+size/8+3;
        unsigned top=size, next[53]{}, count=0;
        for(unsigned s=0;s<=last;++s) {
            REQUIRE(counts[s]>=-1);
            if(counts[s]<0) { REQUIRE(top); rows[--top].sym=s; next[s]=1; }
            else next[s]=counts[s];
            count+=next[s];
        }
        REQUIRE(count==size && top>0);
        unsigned position=0;
        for(unsigned s=0;s<=last;++s) for(int j=0;j<counts[s];++j) {
            rows[position].sym=s;
            do { position=(position+step)&(size-1); } while(position>=top);
        }
        REQUIRE(position==0);
        for(unsigned i=0;i<size;++i) {
            Row &r=rows[i];
            unsigned n=next[r.sym]++;
            REQUIRE(n>0 && n<2*size);
            r.nb=log-(31-__builtin_clz(n));
            r.base=(n<<r.nb)-size;
        }
    }
    Row get(unsigned state) const {
        REQUIRE(state<(1u<<log));
        return rows[state];
    }
};

static unsigned len(Bits &bits, bool match, unsigned code, U &extra) {
    static const unsigned LL[]={1,1,1,1,2,2,3,3,4,6,7,8,9,10,11,12,13,14,15,16};
    static const unsigned ML[]={1,1,1,1,2,2,3,3,4,4,5,7,8,9,10,11,12,13,14,15,16};
    REQUIRE(code<=(match?52:35));
    unsigned first=match?32:16, base=match?3:0;
    if(code<first) return base+code;
    base+=first;
    const unsigned *v=match?ML:LL;
    for(unsigned i=first;i<code;++i) base+=1u<<v[i-first];
    extra+=v[code-first];
    return base+bits.get(v[code-first]);
}

// out: sequences, matched bytes, section bytes, section header/table bits,
// offset/length/literal extra bits, state bits, padding bits, decoded bytes, blocks.
extern "C" int scan(const Byte *frame,size_t n,const Byte *raw,size_t raw_n,U *hist,U *out) {
    try {
        ZSTD_frameHeader fh{};
        REQUIRE(ZSTD_getFrameHeader(&fh,frame,n)==0 && !fh.dictID && fh.frameContentSize==raw_n);
        const Byte *p=frame+fh.headerSize, *end=frame+n;
        Table tables[3];
        unsigned rep[]={1,4,8};
        size_t pos=0;
        int last=0;
        while(!last) {
            REQUIRE(end-p>=3);
            const unsigned h=p[0]+256u*p[1]+65536u*p[2];
            p+=3;
            last=h&1;
            const unsigned type=(h>>1)&3, sz=h>>3;
            REQUIRE(type<3 && sz<=fh.blockSizeMax && end-p>=(type==1?1:sz));
            if(type<2) { pos+=sz; p+=type==1?1:sz; continue; }
            const Byte *stop=p+sz;
            REQUIRE(sz>=2);
            U a=0;
            for(unsigned i=0;i<std::min(5u,sz);++i) a|=U(p[i])<<(8*i);
            unsigned kind=a&3, fmt=(a>>2)&3, literals, size;
            if(kind<2) {
                const unsigned bytes=fmt==3?3:fmt==1?2:1;
                literals=(a&((1u<<(8*bytes))-1))>>(bytes==1?3:4);
                size=bytes+(kind?1:literals);
            } else {
                unsigned bits=fmt<2?10:fmt==2?14:18;
                literals=(a>>4)&((1u<<bits)-1);
                size=(4+2*bits)/8+((a>>(4+bits))&((1u<<bits)-1));
            }
            REQUIRE(size<sz);
            p+=size;
            const Byte *start=p;
            out[2]+=stop-p;
            out[10]++;
            unsigned count=*p++;
            if(count==0) { REQUIRE(p==stop); out[3]+=8; pos+=literals; continue; }
            if(count==255) { REQUIRE(stop-p>=2); count=0x7f00+p[0]+256u*p[1]; p+=2; }
            else if(count>=128) { REQUIRE(p<stop); count=256*(count-128)+*p++; }
            REQUIRE(p<stop && count>0 && !(*p&3));
            unsigned modes=*p++;
            for(int i=0;i<3;++i) tables[i].load(i,(modes>>(6-2*i))&3,p,stop);
            out[3]+=8*(p-start);
            Bits bits(p,stop);
            out[8]+=(stop-p)*8-bits.end;
            unsigned state[3]{};
            for(int i=0;i<3;++i) { state[i]=bits.get(tables[i].log); out[7]+=tables[i].log; }
            size_t before=pos;
            for(unsigned j=0;j<count;j++) {
                Table::Row row[3];
                for(int i=0;i<3;++i) row[i]=tables[i].get(state[i]);
                const unsigned code=row[1].sym;
                REQUIRE(code<=31);
                out[4]+=code;
                const unsigned value=(1u<<code)+bits.get(code);
                unsigned ml=len(bits,true,row[2].sym,out[5]), ll=len(bits,false,row[0].sym,out[6]);
                REQUIRE(ll<=literals && ml<=131072);
                literals-=ll;
                pos+=ll;
                unsigned offset;
                if(value>3) {
                    offset=value-3;
                    rep[2]=rep[1]; rep[1]=rep[0]; rep[0]=offset;
                } else {
                    unsigned idx=value-1+(ll==0);
                    offset=idx==3?rep[0]-1:rep[idx];
                    if(idx>=2) rep[2]=rep[1];
                    if(idx>=1) rep[1]=rep[0];
                    rep[0]=offset;
                }
                REQUIRE(offset && offset<=pos && pos+ml<=raw_n);
                REQUIRE(std::memcmp(raw+pos,raw+pos-offset,ml)==0);
                hist[ml]++;
                out[0]++; out[1]+=ml;
                pos+=ml;
                if(j+1<count) for(int i:{0,2,1}) {
                    state[i]=row[i].base+bits.get(row[i].nb);
                    out[7]+=row[i].nb;
                }
            }
            pos+=literals;
            REQUIRE(bits.end==0 && pos-before<=fh.blockSizeMax);
            p=stop;
        }
        REQUIRE(p+4*fh.checksumFlag==end && pos==raw_n);
        out[9]+=pos;
        U b=0;
        for(int i=3;i<=8;++i) b+=out[i];
        REQUIRE(b==8*out[2]);
        return 0;
    } catch(int line) { return line; }
}

// Offline replay from the two canonical Parquet tables. The linked implementation
// must match the version used for the stored aggregate reference.
extern "C" size_t encode_frame(const Byte *raw, size_t n, int window_log, Byte *dest, size_t cap) {
    if (ZSTD_versionNumber()!=10507) return 0;
    ZSTD_CCtx *ctx=ZSTD_createCCtx();
    if (!ctx) return 0;
    size_t size=0;
    if (!ZSTD_isError(ZSTD_CCtx_setParameter(ctx,ZSTD_c_compressionLevel,3)) &&
        !ZSTD_isError(ZSTD_CCtx_setParameter(ctx,ZSTD_c_enableLongDistanceMatching,1)) &&
        !ZSTD_isError(ZSTD_CCtx_setParameter(ctx,ZSTD_c_windowLog,window_log))) {
        size=ZSTD_compress2(ctx,dest,cap,raw,n);
    }
    ZSTD_freeCCtx(ctx);
    return ZSTD_isError(size)?0:size;
}
