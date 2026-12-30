// Benchmark fixture only. Decode primitive columns into caller-owned arrays.
// No Arrow RecordBatch, list arrays, or IPC. The Parquet library still uses Arrow I/O.
#include <algorithm>
#include <cstdint>
#include <memory>
#include <vector>
#include <parquet/column_reader.h>
#include <parquet/file_reader.h>

namespace {
constexpr int64_t width = 768;

template <class Reader, class T>
bool read(const std::shared_ptr<parquet::ColumnReader>& column, T* output,
          int64_t size, int stride) {
    auto* reader = dynamic_cast<Reader*>(column.get());
    if (!reader) return false;
    std::vector<int16_t> def(8192), rep(8192);
    for (int64_t start = 0; start < size;) {
        int64_t values = 0;
        auto n = reader->ReadBatch(std::min<int64_t>(8192, size - start),
                                   def.data(), rep.data(), output + start, &values);
        // No nulls, empty lists or missing elements in this fixture.
        if (n <= 0 || values != n) return false;
        if (stride > 1) {
            for (int64_t j = 0; j < n; ++j) {
                if (rep[j] != ((start + j) % stride != 0)) return false;
            }
        }
        start += n;
    }
    return !reader->HasNext();
}
}  // namespace

extern "C" int read_vectors(const char* path, int64_t rows, int64_t* ids, float* vectors) {
    try {
        auto file = parquet::ParquetFileReader::OpenFile(path);
        auto meta = file->metadata();
        if (rows < 1 || rows > 8192 || meta->num_rows() != rows || meta->num_columns() != 2)
            return 1;
        int64_t offset = 0;
        for (int i = 0; i < meta->num_row_groups(); ++i) {
            auto group = file->RowGroup(i);
            auto count = group->metadata()->num_rows();
            if (count <= 0 || count > rows - offset) return 2;
            if (!read<parquet::Int64Reader>(group->Column(0), ids + offset, count, 1) ||
                !read<parquet::FloatReader>(group->Column(1), vectors + offset * width,
                                           count * width, width))
                return 3;
            offset += count;
        }
        return offset == rows ? 0 : 4;
    } catch (...) {
        return 5;
    }
}
