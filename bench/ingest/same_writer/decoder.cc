// #1250 fixture-only decoder. No Arrow arrays or Python rows. Caller owns the
// stream. All views expire on next() or close(). Only use with validated kits.
#include <parquet/column_reader.h>
#include <parquet/file_reader.h>
#include <algorithm>
#include <cstdint>
#include <memory>
#include <stdexcept>
#include <string>
#include <vector>

namespace {
constexpr int64_t batch = 2048;
void require(bool ok) {
    if (!ok) throw std::runtime_error("unexpected fixture");
}
struct Block {
    const int64_t* ids;
    const int64_t* nums;
    const char* text;
    const int32_t* ends; // negative end means null, empty string repeats previous offset
    const float* floats;
};
struct Reader {
    std::unique_ptr<parquet::ParquetFileReader> file;
    std::shared_ptr<parquet::RowGroupReader> group;
    std::shared_ptr<parquet::ColumnReader> keys, values;
    std::vector<int64_t> ids, nums;
    std::vector<int16_t> def, rep;
    std::vector<parquet::ByteArray> strings;
    std::string bytes;
    std::vector<int32_t> ends;
    std::vector<float> floats;
    int64_t left = 0, total = 0;
    int index = 0, width; // 0 integers, -1 nullable strings, >0 dense floats
    Reader(const char* name, int w) : file(parquet::ParquetFileReader::OpenFile(name)),
        ids(batch), def(8192), rep(8192), width(w) {
        auto m = file->metadata();
        require(m->num_columns() == 2 && m->num_rows() > 0);
        auto k = m->schema()->Column(0), v = m->schema()->Column(1);
        require(k->name()=="id" && k->max_repetition_level()==0 && k->max_definition_level()==1);
        require(v->path()->ToDotString()==(w>0 ? "val.list.element" : "val"));
        require(v->max_repetition_level()==(w>0) && v->max_definition_level()==(w>0 ? 3 : 1));
        if (w == -1) { strings.resize(batch); ends.resize(batch); }
        else if (!w) nums.resize(batch);
        else { require(w == 8 || w == 768); floats.resize(batch*w); }
    }

    template<class R, class T>
    void dense(parquet::ColumnReader* col, T* dest, int64_t count, int stride) {
        auto& reader = dynamic_cast<R&>(*col);
        for (int64_t start=0; start<count;) {
            int64_t n=0;
            auto got=reader.ReadBatch(std::min<int64_t>(8192,count-start),
                                      def.data(),rep.data(),dest+start,&n);
            require(got>0 && n==got);
            if (stride>1)
                for(int64_t j=0;j<got;++j) require(rep[j]==((start+j)%stride!=0));
            start+=got;
        }
    }

    void text(int64_t rows) {
        auto& reader = dynamic_cast<parquet::ByteArrayReader&>(*values);
        bytes.clear();
        for(int64_t start=0;start<rows;) {
            int64_t n=0;
            auto got=reader.ReadBatch(rows-start,def.data(),nullptr,strings.data(),&n);
            require(got>0);
            int64_t at=0;
            for(int64_t j=0;j<got;++j) {
                if(!def[j]) { ends[start+j]=-1; continue; }
                require(def[j]==1 && at<n);
                const auto& s=strings[at++];
                require(s.len<1024);
                if (s.len) bytes.append(reinterpret_cast<const char*>(s.ptr),s.len);
                ends[start+j]=static_cast<int32_t>(bytes.size());
            }
            require(at==n);
            start+=got;
        }
    }

    int next(Block& out) {
        if (!left) {
            if (index==file->metadata()->num_row_groups()) {
                require(total==file->metadata()->num_rows());
                return 0;
            }
            keys.reset(); values.reset();
            group=file->RowGroup(index++);
            left=group->metadata()->num_rows();
            require(left>0 && left<=file->metadata()->num_rows()-total);
            keys=group->Column(0); values=group->Column(1);
        }
        auto n=std::min(left,batch);
        dense<parquet::Int64Reader>(keys.get(),ids.data(),n,1);
        if (!width) dense<parquet::Int64Reader>(values.get(),nums.data(),n,1);
        else if (width<0) text(n);
        else dense<parquet::FloatReader>(values.get(),floats.data(),n*width,width);
        left-=n; total+=n;
        if(!left) require(!keys->HasNext() && !values->HasNext());
        out={ids.data(),nums.data(),bytes.data(),ends.data(),floats.data()};
        return static_cast<int>(n);
    }
};
}
extern "C" void* pq_start(const char* name,int w) noexcept {
    try { return new Reader(name,w); } catch(...) { return nullptr; }
}
extern "C" int pq_next(void* reader,Block* block) noexcept {
    try { return static_cast<Reader*>(reader)->next(*block); } catch(...) { return -1; }
}
extern "C" void pq_close(void* reader) noexcept { delete static_cast<Reader*>(reader); }
