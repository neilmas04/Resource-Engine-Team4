#define _WINSOCK_DEPRECATED_NO_WARNINGS
#define NOMINMAX
#include <winsock2.h>
#include <windows.h>
#include <algorithm>
#include <chrono>
#include <cstdlib>
#include <cstring>
#include <iomanip>
#include <iostream>
#include <memory>
#include <sstream>
#include <string>
#include <vector>

#ifdef _MSC_VER
#pragma comment(lib, "ws2_32.lib")
#endif

namespace {

enum class WorkerMode {
    Native,
    Docker
};

struct WorkloadSpec {
    int workerId = 1;
    int wlId = 0;
    int cpuUnits = 1;
    int ramMb = 64;
    int durationSec = 5;
    SOCKET notifySock = INVALID_SOCKET;
    bool notifyStart = false;
};

struct WorkloadExecResult {
    bool launched = false;
    DWORD pid = 0;
    DWORD exitCode = 0;
    double execMs = 0.0;
};

struct LocalCaps {
    int logicalCpus = 1;
    unsigned long long totalRamMb = 512;
    unsigned long long availRamMb = 256;
    int usableRamMb = 256;
};

CRITICAL_SECTION gIoCs;

LocalCaps queryLocalNodeCaps() {
    LocalCaps caps{};

    SYSTEM_INFO sysInfo{};
    GetSystemInfo(&sysInfo);
    caps.logicalCpus = (sysInfo.dwNumberOfProcessors > 0)
        ? static_cast<int>(sysInfo.dwNumberOfProcessors)
        : 1;

    MEMORYSTATUSEX memStatus{};
    memStatus.dwLength = sizeof(memStatus);
    if (GlobalMemoryStatusEx(&memStatus)) {
        caps.totalRamMb = static_cast<unsigned long long>(memStatus.ullTotalPhys / (1024ULL * 1024ULL));
        caps.availRamMb = static_cast<unsigned long long>(memStatus.ullAvailPhys / (1024ULL * 1024ULL));
    }

    // Reserve OS headroom so workloads do not starve the VM operating system.
    unsigned long long usable = (caps.availRamMb > 512ULL)
        ? (caps.availRamMb - 256ULL)
        : (caps.availRamMb * 3ULL / 4ULL);
    if (usable > 16384ULL) usable = 16384ULL;
    if (usable < 128ULL) usable = 128ULL;
    caps.usableRamMb = static_cast<int>(usable);
    return caps;
}

bool parseField(const std::string& msg, const std::string& key, std::string& outVal) {
    std::string token = key + "=";
    size_t pos = msg.find(token);
    while (pos != std::string::npos) {
        if (pos == 0 || msg[pos - 1] == '|') {
            pos += token.size();
            size_t end = msg.find('|', pos);
            if (end == std::string::npos) end = msg.find('\n', pos);
            outVal = (end == std::string::npos) ? msg.substr(pos) : msg.substr(pos, end - pos);
            return true;
        }
        pos = msg.find(token, pos + 1);
    }
    return false;
}

std::string recvLine(SOCKET sock) {
    std::string line;
    char ch = '\0';
    while (true) {
        int n = recv(sock, &ch, 1, 0);
        if (n <= 0) break;
        if (ch == '\n') break;
        if (ch != '\r') line.push_back(ch);
    }
    return line;
}

bool sendAll(SOCKET sock, const std::string& data) {
    size_t totalSent = 0;
    while (totalSent < data.size()) {
        int sent = send(sock, data.c_str() + totalSent, static_cast<int>(data.size() - totalSent), 0);
        if (sent == SOCKET_ERROR) return false;
        totalSent += static_cast<size_t>(sent);
    }
    return true;
}

std::string getCurrentExeDir() {
    char path[MAX_PATH] = {0};
    DWORD len = GetModuleFileNameA(nullptr, path, MAX_PATH);
    if (len == 0) return ".";
    std::string full(path, len);
    size_t sep = full.find_last_of("\\/");
    return (sep == std::string::npos) ? "." : full.substr(0, sep);
}

std::string getWorkloadRunnerPath() {
    std::string candidate = getCurrentExeDir() + "\\workload_runner.exe";
    DWORD attrs = GetFileAttributesA(candidate.c_str());
    if (attrs != INVALID_FILE_ATTRIBUTES && !(attrs & FILE_ATTRIBUTE_DIRECTORY)) {
        return candidate;
    }
    return "workload_runner.exe";
}

WorkloadExecResult launchAndAwaitProcess(const char* appName,
                                         const std::string& cmdLine,
                                         const WorkloadSpec& spec) {
    WorkloadExecResult res{};

    STARTUPINFOA si;
    PROCESS_INFORMATION pi;
    ZeroMemory(&si, sizeof(si));
    si.cb = sizeof(si);
    ZeroMemory(&pi, sizeof(pi));

    std::vector<char> buf(cmdLine.begin(), cmdLine.end());
    buf.push_back('\0');

    auto t0 = std::chrono::steady_clock::now();
    BOOL ok = CreateProcessA(
        appName,
        buf.data(),
        nullptr,
        nullptr,
        FALSE,
        CREATE_NO_WINDOW,
        nullptr,
        nullptr,
        &si,
        &pi
    );

    if (!ok) {
        res.launched = false;
        res.pid = 0;
        res.exitCode = GetLastError();
        res.execMs = 0.0;
        return res;
    }

    res.launched = true;
    res.pid = pi.dwProcessId;

    if (spec.notifyStart && spec.notifySock != INVALID_SOCKET) {
        std::string startMsg = "STARTED|WORKER=" + std::to_string(spec.workerId) +
                               "|WL=" + std::to_string(spec.wlId) +
                               "|PID=" + std::to_string(res.pid) + "\n";
        sendAll(spec.notifySock, startMsg);
    }

    WaitForSingleObject(pi.hProcess, INFINITE);
    auto t1 = std::chrono::steady_clock::now();

    res.exitCode = 0;
    GetExitCodeProcess(pi.hProcess, &res.exitCode);
    res.execMs = std::chrono::duration<double, std::milli>(t1 - t0).count();

    CloseHandle(pi.hThread);
    CloseHandle(pi.hProcess);
    return res;
}

class INodeDriver {
public:
    virtual ~INodeDriver() = default;
    virtual const char* name() const = 0;
    virtual WorkloadExecResult execute(const WorkloadSpec& spec) = 0;
};

class NativeProcessDriver final : public INodeDriver {
public:
    explicit NativeProcessDriver(std::string runnerPath)
        : runnerPath_(std::move(runnerPath)) {}

    const char* name() const override { return "NATIVE"; }

    WorkloadExecResult execute(const WorkloadSpec& spec) override {
        std::ostringstream oss;
        oss << "\"" << runnerPath_ << "\" --cpu " << spec.cpuUnits
            << " --ram " << spec.ramMb
            << " --duration " << spec.durationSec;
        return launchAndAwaitProcess(runnerPath_.c_str(), oss.str(), spec);
    }

private:
    std::string runnerPath_;
};

class DockerContainerDriver final : public INodeDriver {
public:
    const char* name() const override { return "DOCKER"; }

    WorkloadExecResult execute(const WorkloadSpec& spec) override {
        std::ostringstream oss;
        oss << "docker run --rm --name wl-" << spec.wlId
            << " --cpus=" << spec.cpuUnits
            << " --memory=" << spec.ramMb << "m"
            << " alpine:3.19 sh -c \"dd if=/dev/zero of=/dev/null bs=1M count=500 & sleep "
            << spec.durationSec << "\"";
        return launchAndAwaitProcess(nullptr, oss.str(), spec);
    }
};

std::unique_ptr<INodeDriver> createNodeDriver(WorkerMode mode, const std::string& runnerPath) {
    if (mode == WorkerMode::Docker) {
        return std::make_unique<DockerContainerDriver>();
    }
    return std::make_unique<NativeProcessDriver>(runnerPath);
}

struct ClientSessionArg {
    SOCKET clientSocket = INVALID_SOCKET;
    int workerId = 1;
    INodeDriver* driver = nullptr;
};

DWORD WINAPI clientSessionProc(LPVOID param) {
    std::unique_ptr<ClientSessionArg> arg(static_cast<ClientSessionArg*>(param));
    SOCKET clientSocket = arg->clientSocket;
    int workerId = arg->workerId;
    INodeDriver* driver = arg->driver;

    int keepAlive = 1;
    setsockopt(clientSocket, SOL_SOCKET, SO_KEEPALIVE,
               reinterpret_cast<const char*>(&keepAlive), sizeof(keepAlive));

    std::string line;
    while (!(line = recvLine(clientSocket)).empty()) {
        if (line == "PING") {
            sendAll(clientSocket, "PONG|WORKER=" + std::to_string(workerId) + "\n");
            continue;
        }
        if (line == "CAPS") {
            LocalCaps caps = queryLocalNodeCaps();
            std::ostringstream capsOss;
            capsOss << "CAPS|WORKER=" << workerId
                    << "|CPU=" << caps.logicalCpus
                    << "|RAM=" << caps.usableRamMb
                    << "|TOTAL_RAM=" << caps.totalRamMb
                    << "|AVAIL_RAM=" << caps.availRamMb
                    << "|DRIVER=" << driver->name() << "\n";
            sendAll(clientSocket, capsOss.str());
            continue;
        }
        if (line == "QUIT") {
            sendAll(clientSocket, "BYE|WORKER=" + std::to_string(workerId) + "\n");
            break;
        }
        if (line.rfind("SUBMIT|", 0) != 0) {
            sendAll(clientSocket, "ERR|WORKER=" + std::to_string(workerId) + "|MSG=Unknown command\n");
            continue;
        }

        std::string wlStr = "0", cpuStr = "1", ramStr = "64", durStr = "5", notifyStr = "0";
        parseField(line, "WL", wlStr);
        parseField(line, "CPU", cpuStr);
        parseField(line, "RAM", ramStr);
        parseField(line, "DUR", durStr);
        parseField(line, "NOTIFY_START", notifyStr);

        WorkloadSpec spec;
        spec.workerId = workerId;
        spec.wlId = std::atoi(wlStr.c_str());
        spec.cpuUnits = std::max(1, std::atoi(cpuStr.c_str()));
        spec.ramMb = std::max(1, std::atoi(ramStr.c_str()));
        spec.durationSec = std::max(1, std::atoi(durStr.c_str()));
        spec.notifySock = clientSocket;
        spec.notifyStart = (notifyStr == "1");

        WorkloadExecResult res = driver->execute(spec);

        std::ostringstream replyOss;
        if (res.launched && res.exitCode == 0) {
            replyOss << "OK|WORKER=" << workerId
                     << "|WL=" << spec.wlId
                     << "|PID=" << res.pid
                     << "|EXEC_MS=" << std::fixed << std::setprecision(2) << res.execMs
                     << "|EXIT=" << res.exitCode << "\n";
            EnterCriticalSection(&gIoCs);
            std::cout << "[WORKER " << workerId << "] WL=" << spec.wlId
                      << " PID=" << res.pid << " CPU=" << spec.cpuUnits
                      << " RAM_MB=" << spec.ramMb << " DUR=" << spec.durationSec
                      << "s EXEC=" << std::fixed << std::setprecision(2) << res.execMs << " ms\n";
            LeaveCriticalSection(&gIoCs);
        } else if (res.launched) {
            replyOss << "ERR|WORKER=" << workerId
                     << "|WL=" << spec.wlId
                     << "|PID=" << res.pid
                     << "|EXEC_MS=" << std::fixed << std::setprecision(2) << res.execMs
                     << "|EXIT=" << res.exitCode << "\n";
            EnterCriticalSection(&gIoCs);
            std::cerr << "[WORKER " << workerId << "] WL=" << spec.wlId
                      << " child PID=" << res.pid << " exited with code " << res.exitCode << "\n";
            LeaveCriticalSection(&gIoCs);
        } else {
            replyOss << "ERR|WORKER=" << workerId
                     << "|WL=" << spec.wlId
                     << "|WINERR=" << res.exitCode << "\n";
            EnterCriticalSection(&gIoCs);
            std::cerr << "[WORKER " << workerId << "] Failed to spawn WL=" << spec.wlId
                      << " (WinErr=" << res.exitCode << ")\n";
            LeaveCriticalSection(&gIoCs);
        }
        sendAll(clientSocket, replyOss.str());
    }

    closesocket(clientSocket);
    return 0;
}

} // namespace

int main(int argc, char* argv[]) {
    InitializeCriticalSection(&gIoCs);

    int port = 9001;
    int workerId = -1;
    std::string bindAddr = "0.0.0.0";
    WorkerMode mode = WorkerMode::Native;
    int posIndex = 0;

    for (int i = 1; i < argc; ++i) {
        std::string arg = argv[i];
        if (arg == "--mode" && i + 1 < argc) {
            std::string val = argv[++i];
            if (val == "docker") mode = WorkerMode::Docker;
            else mode = WorkerMode::Native;
        } else if (arg == "--mode=docker") {
            mode = WorkerMode::Docker;
        } else if (arg == "--mode=native") {
            mode = WorkerMode::Native;
        } else if (arg == "--bind" && i + 1 < argc) {
            bindAddr = argv[++i];
        } else if (arg.rfind("--bind=", 0) == 0) {
            bindAddr = arg.substr(7);
        } else if (arg == "--help" || arg == "-h") {
            std::cout << "Usage: worker.exe [port] [worker_id] [--bind <ip|0.0.0.0>] [--mode native|docker]\n";
            DeleteCriticalSection(&gIoCs);
            return 0;
        } else {
            if (posIndex == 0) {
                port = std::atoi(arg.c_str());
            } else if (posIndex == 1) {
                workerId = std::atoi(arg.c_str());
            }
            ++posIndex;
        }
    }

    if (port <= 0 || port > 65535) port = 9001;
    if (workerId < 0) {
        workerId = port - 9000;
        if (workerId <= 0) workerId = 1;
    }

    WSADATA wsaData;
    if (WSAStartup(MAKEWORD(2, 2), &wsaData) != 0) {
        std::cerr << "[WORKER " << workerId << "] WSAStartup failed.\n";
        DeleteCriticalSection(&gIoCs);
        return 1;
    }

    SOCKET serverSocket = socket(AF_INET, SOCK_STREAM, IPPROTO_TCP);
    if (serverSocket == INVALID_SOCKET) {
        std::cerr << "[WORKER " << workerId << "] Socket creation failed.\n";
        WSACleanup();
        DeleteCriticalSection(&gIoCs);
        return 1;
    }

    int opt = 1;
    setsockopt(serverSocket, SOL_SOCKET, SO_REUSEADDR, reinterpret_cast<const char*>(&opt), sizeof(opt));

    sockaddr_in serverAddr{};
    serverAddr.sin_family = AF_INET;
    if (bindAddr == "0.0.0.0" || bindAddr == "*") {
        serverAddr.sin_addr.s_addr = htonl(INADDR_ANY);
    } else {
        unsigned long parsedAddr = inet_addr(bindAddr.c_str());
        if (parsedAddr == INADDR_NONE) {
            std::cerr << "[WORKER " << workerId << "] Invalid --bind IP '" << bindAddr << "'.\n";
            closesocket(serverSocket);
            WSACleanup();
            DeleteCriticalSection(&gIoCs);
            return 1;
        }
        serverAddr.sin_addr.s_addr = parsedAddr;
    }
    serverAddr.sin_port = htons(static_cast<u_short>(port));

    if (bind(serverSocket, reinterpret_cast<sockaddr*>(&serverAddr), sizeof(serverAddr)) == SOCKET_ERROR) {
        std::cerr << "[WORKER " << workerId << "] Bind failed on " << bindAddr << ":" << port << ".\n";
        closesocket(serverSocket);
        WSACleanup();
        DeleteCriticalSection(&gIoCs);
        return 1;
    }

    if (listen(serverSocket, 64) == SOCKET_ERROR) {
        std::cerr << "[WORKER " << workerId << "] Listen failed.\n";
        closesocket(serverSocket);
        WSACleanup();
        DeleteCriticalSection(&gIoCs);
        return 1;
    }

    std::string runnerPath = getWorkloadRunnerPath();
    std::unique_ptr<INodeDriver> driver = createNodeDriver(mode, runnerPath);
    LocalCaps localCaps = queryLocalNodeCaps();

    std::cout << "[WORKER " << workerId << "] Multi-slot OS daemon (INodeDriver="
              << driver->name() << ") listening on " << bindAddr << ":" << port << "\n";
    std::cout << "[WORKER " << workerId << "] Local VM Caps: " << localCaps.logicalCpus
              << " CPU, " << localCaps.usableRamMb << " MB usable / "
              << localCaps.availRamMb << " MB free / " << localCaps.totalRamMb << " MB total\n";
    if (mode == WorkerMode::Native) {
        std::cout << "[WORKER " << workerId << "] Runner binary: " << runnerPath << "\n";
    }

    while (true) {
        sockaddr_in clientAddr{};
        int clientAddrSize = sizeof(clientAddr);
        SOCKET clientSocket = accept(serverSocket, reinterpret_cast<sockaddr*>(&clientAddr), &clientAddrSize);
        if (clientSocket == INVALID_SOCKET) continue;

        auto* sessionArg = new ClientSessionArg{clientSocket, workerId, driver.get()};
        HANDLE hThread = CreateThread(nullptr, 0, clientSessionProc, sessionArg, 0, nullptr);
        if (hThread) {
            CloseHandle(hThread);
        } else {
            delete sessionArg;
            closesocket(clientSocket);
        }
    }

    closesocket(serverSocket);
    WSACleanup();
    DeleteCriticalSection(&gIoCs);
    return 0;
}
