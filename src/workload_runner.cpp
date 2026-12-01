#define NOMINMAX
#include <windows.h>
#include <chrono>
#include <cmath>
#include <cstdlib>
#include <cstring>
#include <iostream>
#include <string>
#include <vector>

namespace {

struct CpuBurnArg {
    std::chrono::steady_clock::time_point deadline;
    int threadIndex;
};

DWORD WINAPI cpuBurnThreadProc(LPVOID param) {
    CpuBurnArg* arg = static_cast<CpuBurnArg*>(param);
    const auto deadline = arg->deadline;

    // Tight floating-point 4x4 matrix multiplication loop to saturate a CPU core.
    double a[16];
    double b[16];
    double c[16];
    for (int i = 0; i < 16; ++i) {
        a[i] = 1.0001 + 0.01 * static_cast<double>((i + arg->threadIndex) % 7);
        b[i] = 0.9997 + 0.02 * static_cast<double>((i * 3 + 1) % 5);
        c[i] = 0.0;
    }

    volatile double sink = 0.0;
    unsigned long long iter = 0;

    while (true) {
        for (int batch = 0; batch < 25000; ++batch) {
            for (int r = 0; r < 4; ++r) {
                for (int col = 0; col < 4; ++col) {
                    double sum = 0.0;
                    for (int k = 0; k < 4; ++k) {
                        sum += a[r * 4 + k] * b[k * 4 + col];
                    }
                    c[r * 4 + col] = sum * 0.999999 + 0.000001;
                }
            }
            a[iter & 15] = std::sin(c[(iter + 3) & 15]) + 1.5;
            b[(iter + 5) & 15] = std::cos(c[(iter + 7) & 15]) + 1.5;
            ++iter;
        }
        sink = c[0] + c[5] + c[10] + c[15];
        if (std::chrono::steady_clock::now() >= deadline) {
            break;
        }
    }

    (void)sink;
    return 0;
}

void printUsage(const char* prog) {
    std::cerr << "Usage: " << prog << " --cpu <num_threads> --ram <mb> --duration <sec>\n";
}

} // namespace

int main(int argc, char* argv[]) {
    int numThreads = 1;
    int ramMb = 64;
    int durationSec = 5;

    for (int i = 1; i < argc; ++i) {
        std::string arg = argv[i];
        if (arg == "--cpu" && i + 1 < argc) {
            numThreads = std::atoi(argv[++i]);
        } else if (arg == "--ram" && i + 1 < argc) {
            ramMb = std::atoi(argv[++i]);
        } else if (arg == "--duration" && i + 1 < argc) {
            durationSec = std::atoi(argv[++i]);
        } else if (arg == "--help" || arg == "-h") {
            printUsage(argv[0]);
            return 0;
        }
    }

    if (numThreads < 1) numThreads = 1;
    if (ramMb < 1) ramMb = 1;
    if (durationSec < 1) durationSec = 1;

    const SIZE_T allocBytes = static_cast<SIZE_T>(ramMb) * 1024ULL * 1024ULL;
    volatile unsigned char* memBlock = static_cast<volatile unsigned char*>(
        VirtualAlloc(nullptr, allocBytes, MEM_COMMIT | MEM_RESERVE, PAGE_READWRITE));

    if (!memBlock) {
        std::cerr << "[workload_runner] VirtualAlloc failed for " << ramMb
                  << " MB (GetLastError=" << GetLastError() << ")\n";
        return 2;
    }

    // Touch every 4 KB page with 0xAA so Windows commits physical Working Set RAM.
    const SIZE_T pageStride = 4096ULL;
    for (SIZE_T offset = 0; offset < allocBytes; offset += pageStride) {
        memBlock[offset] = 0xAA;
    }

    const auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(durationSec);

    std::vector<CpuBurnArg> threadArgs(static_cast<size_t>(numThreads));
    std::vector<HANDLE> threads;
    threads.reserve(static_cast<size_t>(numThreads));

    for (int i = 0; i < numThreads; ++i) {
        threadArgs[static_cast<size_t>(i)] = CpuBurnArg{deadline, i};
        HANDLE h = CreateThread(nullptr, 0, cpuBurnThreadProc, &threadArgs[static_cast<size_t>(i)], 0, nullptr);
        if (h) {
            threads.push_back(h);
        }
    }

    // Fallback if thread creation failed for all threads.
    if (threads.empty()) {
        CpuBurnArg fallback{deadline, 0};
        cpuBurnThreadProc(&fallback);
    } else {
        for (HANDLE h : threads) {
            WaitForSingleObject(h, INFINITE);
            CloseHandle(h);
        }
    }

    VirtualFree(const_cast<unsigned char*>(memBlock), 0, MEM_RELEASE);
    return 0;
}
