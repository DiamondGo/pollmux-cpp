#pragma once

// A child process whose first stdout line is "LISTEN <addr>", killed when
// the test is done. POSIX only for now.

#include <cstdio>
#include <string>

#ifndef _WIN32
#include <signal.h>
#include <sys/types.h>
#include <sys/wait.h>
#endif

namespace check {

class Child {
 public:
  /// Runs cmd through the shell; listen() is empty if it did not report
  /// one.
  explicit Child(const std::string& cmd) {
#ifndef _WIN32
    std::string sh = "echo $$; exec " + cmd;
    f_ = popen(sh.c_str(), "r");
    if (!f_) return;
    char line[512] = {};
    if (!std::fgets(line, sizeof line, f_)) return;
    pid_ = std::stoi(line);
    if (!std::fgets(line, sizeof line, f_)) return;
    std::string s = line;
    if (s.rfind("LISTEN ", 0) != 0) return;
    listen_ = s.substr(7, s.find_last_not_of("\r\n") - 6);
#else
    (void)cmd;
#endif
  }
  ~Child() {
#ifndef _WIN32
    if (pid_ > 0) kill(pid_, SIGTERM);
    if (f_) pclose(f_);
#endif
  }
  Child(const Child&) = delete;
  Child& operator=(const Child&) = delete;

  const std::string& listen() const { return listen_; }

 private:
  std::FILE* f_ = nullptr;
  int pid_ = 0;
  std::string listen_;
};

}  // namespace check
