/* Assignment 4 kernels adapted from Assignments 1 and 3.
 * See docs/IMPLEMENTATION.md for source versions and storage adaptations.
 */
#include <stdint.h>
#include <stddef.h>
#include <omp.h>

#ifdef _WIN32
#define EXPORT __declspec(dllexport)
#else
#define EXPORT
#endif

/* Assignment 1 basic i-j-k multiplication, using contiguous int32 storage. */
EXPORT void multiply_basic(const int32_t *a, const int32_t *b, int32_t *c, int n) {
    for (int i = 0; i < n; ++i) {
        for (int j = 0; j < n; ++j) {
            int32_t sum = 0;
            for (int k = 0; k < n; ++k)
                sum += a[(size_t)i*n+k] * b[(size_t)k*n+j];
            c[(size_t)i*n+j] = sum;
        }
    }
}

/* Single-thread worker kernel: a contains rows complete rows of A. */
EXPORT void multiply_rows(const int32_t *a, const int32_t *b, int32_t *c,
                          int rows, int n) {
    for (int i = 0; i < rows; ++i) {
        for (int j = 0; j < n; ++j) c[(size_t)i*n+j] = 0;
        for (int k = 0; k < n; ++k) {
            int32_t value = a[(size_t)i*n+k];
            for (int j = 0; j < n; ++j)
                c[(size_t)i*n+j] += value * b[(size_t)k*n+j];
        }
    }
}

/* Assignment 3 row-parallel i-k-j kernel, without the optional SIMD pragma. */
EXPORT int multiply_parallel(const int32_t *a, const int32_t *b, int32_t *c,
                             int n, int requested_threads) {
    int actual_threads = 1;
    omp_set_dynamic(0);
    omp_set_num_threads(requested_threads);
    #pragma omp parallel default(none) shared(a, b, c, n, actual_threads)
    {
        #pragma omp single
        actual_threads = omp_get_num_threads();
        #pragma omp for schedule(static)
        for (int i = 0; i < n; ++i) {
            for (int j = 0; j < n; ++j) c[(size_t)i*n+j] = 0;
            for (int k = 0; k < n; ++k) {
                int32_t value = a[(size_t)i*n+k];
                for (int j = 0; j < n; ++j)
                    c[(size_t)i*n+j] += value * b[(size_t)k*n+j];
            }
        }
    }
    return actual_threads;
}
