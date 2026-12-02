// Standalone statement reader for the designated external CTP host.
// No public/private streams, settlement confirmation, or trading requests.
#include "ThostFtdcTraderApi.h"
#include <cctype>
#include <chrono>
#include <condition_variable>
#include <cstdlib>
#include <cstring>
#include <dlfcn.h>
#include <fstream>
#include <iostream>
#include <mutex>
#include <stdexcept>
#include <string>
#include <thread>

using namespace std::chrono_literals;
static std::string env(const char *name) {
  const char *v = std::getenv(name);
  if (!v || !*v)
    throw std::runtime_error("missing input");
  return v;
}
template <size_t N> static std::string field(const char (&s)[N]) {
  return {s, strnlen(s, N)};
}
template <size_t N> static void put(char (&out)[N], const std::string &v) {
  if (v.size() >= N)
    throw std::runtime_error("field width");
  std::memcpy(out, v.data(), v.size());
}
struct Session : CThostFtdcTraderSpi {
  CThostFtdcTraderApi *api;
  const std::string broker = env("Q_BROKER"), user = env("Q_USER");
  CThostFtdcReqAuthenticateField auth{};
  CThostFtdcReqUserLoginField login{};
  std::mutex mutex;
  std::condition_variable cv;
  bool connected = false, authenticated = false, finished = false;
  std::string fatal, day, bytes;
  int request = 2, response_error = 0;

  explicit Session(CThostFtdcTraderApi *a) : api(a) {
    put(login.BrokerID, broker);
    put(login.UserID, user);
    put(login.Password, env("Q_PASSWORD"));
    if (env("Q_AUTH_REQUIRED") == "1") {
      put(auth.BrokerID, broker);
      put(auth.UserID, user);
      put(auth.AppID, env("Q_APP"));
      put(auth.AuthCode, env("Q_AUTH"));
    }
  }
  void stop(const char *stage, int code) {
    if (fatal.empty())
      fatal = std::string(stage) + " " + std::to_string(code);
    cv.notify_all();
  }
  void check(const char *stage, int code) {
    if (code)
      stop(stage, code);
  }
  void OnFrontConnected() override {
    std::lock_guard lock(mutex);
    if (connected || !fatal.empty()) {
      stop("reconnection", 0);
      return;
    }
    connected = true;
    if (*auth.AppID)
      check("auth_submit", api->ReqAuthenticate(&auth, 1));
    else
      check("login_submit", api->ReqUserLogin(&login, 2));
  }
  void OnFrontDisconnected(int code) override {
    std::lock_guard lock(mutex);
    stop("disconnect", code);
  }
  void OnRspAuthenticate(CThostFtdcRspAuthenticateField *r,
                         CThostFtdcRspInfoField *e, int id,
                         bool last) override {
    std::lock_guard lock(mutex);
    if (id != 1 || !last || !fatal.empty())
      return;
    if (!r || (e && e->ErrorID)) {
      stop("auth", e ? e->ErrorID : 0);
      return;
    }
    check("login_submit", api->ReqUserLogin(&login, 2));
  }
  void OnRspUserLogin(CThostFtdcRspUserLoginField *r, CThostFtdcRspInfoField *e,
                      int id, bool last) override {
    std::lock_guard lock(mutex);
    if (id != 2 || !last || !fatal.empty())
      return;
    if (!r || (e && e->ErrorID) || field(r->BrokerID) != broker ||
        field(r->UserID) != user) {
      stop("login", e ? e->ErrorID : 0);
      return;
    }
    authenticated = true;
    cv.notify_all();
  }
  void OnRspQrySettlementInfo(CThostFtdcSettlementInfoField *r,
                              CThostFtdcRspInfoField *e, int id,
                              bool last) override {
    std::lock_guard lock(mutex);
    if (id != request || finished || !fatal.empty())
      return;
    if (e && e->ErrorID)
      response_error = e->ErrorID;
    if (r) {
      const auto d = field(r->TradingDay), b = field(r->BrokerID),
                 u = field(r->InvestorID), c = field(r->CurrencyID);
      if ((!d.empty() && d != day) || (!b.empty() && b != broker) ||
          (!u.empty() && u != user) || (!c.empty() && c != "CNY")) {
        stop("identity", 0);
        return;
      }
      if (bytes.size() > 16 * 1024 * 1024) {
        stop("oversize", 0);
        return;
      }
      bytes += field(r->Content); // Some counters use the same SequenceNo for
                                  // every fragment.
    }
    if (last || response_error) {
      finished = true;
      cv.notify_all();
    }
  }
  void OnRspError(CThostFtdcRspInfoField *e, int id, bool) override {
    std::lock_guard lock(mutex);
    if (id == request && authenticated) {
      response_error = e && e->ErrorID ? e->ErrorID : -1;
      finished = true;
      cv.notify_all();
    } else
      stop("broker", e ? e->ErrorID : 0);
  }
  void run(int argc, char **argv) {
    std::unique_lock lock(mutex);
    if (!cv.wait_for(lock, 35s,
                     [&] { return authenticated || !fatal.empty(); }))
      stop("login_timeout", 0);
    for (int i = 1; i < argc && fatal.empty(); ++i) {
      day = argv[i];
      CThostFtdcQrySettlementInfoField q{};
      put(q.BrokerID, broker);
      put(q.InvestorID, user);
      put(q.TradingDay, day);
      put(q.CurrencyID, "CNY");
      ++request;
      finished = false;
      response_error = 0;
      bytes.clear();
      int id = request;
      lock.unlock();
      std::this_thread::sleep_for(1200ms);
      int sent = api->ReqQrySettlementInfo(&q, id);
      lock.lock();
      if (sent) {
        stop("query_submit", sent);
        break;
      }
      if (!cv.wait_for(lock, 40s, [&] { return finished || !fatal.empty(); }))
        stop("query_timeout", 0);
      if (!fatal.empty())
        break;
      if (response_error || bytes.empty()) {
        std::cout << day << " unavailable " << response_error << std::endl;
      } else {
        std::ofstream out(day + ".raw", std::ios::binary);
        out.write(bytes.data(), bytes.size());
        out.close();
        if (!out) {
          stop("output", 0);
          break;
        }
        std::cout << day << " received" << std::endl;
      }
    }
    if (!fatal.empty())
      throw std::runtime_error(fatal);
  }
};
int main(int argc, char **argv) {
  try {
    if (argc < 2 || argc > 33)
      return 2;
    std::string machine;
    std::ifstream("/etc/machine-id") >> machine;
    if (machine.empty() || env("Q_EXTERNAL_MACHINE_ID") != machine)
      return 2;
    for (int i = 1; i < argc; ++i) {
      std::string d = argv[i];
      if (d.size() != 8 ||
          d.find_first_not_of("0123456789") != std::string::npos)
        return 2;
    }
    void *lib = dlopen(env("Q_SDK").c_str(), RTLD_NOW | RTLD_LOCAL);
    if (!lib)
      return 3;
    auto create =
        reinterpret_cast<decltype(&CThostFtdcTraderApi::CreateFtdcTraderApi)>(
            dlsym(lib, "_ZN19CThostFtdcTraderApi19CreateFtdcTraderApiEPKcb"));
    if (!create)
      return 3;
    auto *a = create("./flow/", env("Q_PROD") == "1");
    if (!a)
      return 3;
    Session s(a);
    auto front = env("Q_FRONT");
    a->RegisterSpi(&s);
    a->RegisterFront(front.data());
    a->Init();
    int result = 0;
    try {
      s.run(argc, argv);
    } catch (const std::exception &e) {
      std::cerr << e.what() << std::endl;
      result = 4;
    }
    a->RegisterSpi(nullptr);
    a->Release();
    return result;
  } catch (const std::exception &) {
    return 5;
  }
}
