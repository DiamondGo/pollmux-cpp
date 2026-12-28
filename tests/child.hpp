#pragma once

// A child process whose first stdout line is "LISTEN <addr>", killed when
// the test is done.

#include <cstdio>
#include <string>

#ifdef _WIN32
#include <windows.h>
#else
#include <signal.h>
#include <sys/types.h>
#include <sys/wait.h>
#endif

namespace check {

class Child {
 public:
  /// Runs cmd (through the shell on POSIX; as a command line on Windows);
  /// listen() is empty if it did not report one.
  explicit Child(const std::string& cmd) {
#ifndef _WIN32
    std::string sh = "echo $$; exec " + cmd;
    f_ = popen(sh.c_str(), "r");
    if (!f_) return;
    char line[512] = {};
    if (!std::fgets(line, sizeof line, f_)) return;
    pid_ = std::stoi(line);
    if (!std::fgets(line, sizeof line, f_)) return;
    parse(line);
#else
    SECURITY_ATTRIBUTES sa{sizeof sa, nullptr, TRUE};
    HANDLE write_end = nullptr;
    if (!CreatePipe(&read_, &write_end, &sa, 0)) return;
    SetHandleInformation(read_, HANDLE_FLAG_INHERIT, 0);
    STARTUPINFOA si{};
    si.cb = sizeof si;
    si.dwFlags = STARTF_USESTDHANDLES;
    si.hStdInput = GetStdHandle(STD_INPUT_HANDLE);
    si.hStdOutput = write_end;
    si.hStdError = GetStdHandle(STD_ERROR_HANDLE);
    std::string line = cmd;
    BOOL ok = CreateProcessA(nullptr, line.data(), nullptr, nullptr, TRUE, 0, nullptr, nullptr, &si, &pi_);
    CloseHandle(write_end);
    if (!ok) return;
    std::string got;
    char c;
    DWORD n;
    while (got.size() < 512 && ReadFile(read_, &c, 1, &n, nullptr) && n == 1 && c != '\n') got += c;
    parse(got);
#endif
  }
  ~Child() {
#ifndef _WIN32
    if (pid_ > 0) kill(pid_, SIGTERM);
    if (f_) pclose(f_);
#else
    if (pi_.hProcess) {
      TerminateProcess(pi_.hProcess, 1);
      WaitForSingleObject(pi_.hProcess, 5000);
      CloseHandle(pi_.hProcess);
      CloseHandle(pi_.hThread);
    }
    if (read_) CloseHandle(read_);
#endif
  }
  Child(const Child&) = delete;
  Child& operator=(const Child&) = delete;

  const std::string& listen() const { return listen_; }

 private:
  void parse(const std::string& s) {
    if (s.rfind("LISTEN ", 0) != 0) return;
    auto end = s.find_last_not_of("\r\n");
    listen_ = s.substr(7, end - 6);
  }

#ifdef _WIN32
  HANDLE read_ = nullptr;
  PROCESS_INFORMATION pi_{};
#else
  std::FILE* f_ = nullptr;
  int pid_ = 0;
#endif
  std::string listen_;
};

}  // namespace check
