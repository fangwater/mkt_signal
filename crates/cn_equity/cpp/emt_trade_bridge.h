#pragma once
#include <cstddef>
#include <cstdint>

// `kind` is a value of Kind in src/emt/msg.rs. `body` points to the SDK struct of
// that callback or is null; `error` points to an EMTRI or is null. Both are
// valid only during the call.
using EmtTradeCallback = void (*)(void* context, uint32_t kind, int32_t request, bool last, const void* error,
                                  const void* body, size_t size);

extern "C" {
// Sizes, then field offsets, of the SDK structs mirrored in src/emt/sdk.rs.
size_t emt_trade_layout(size_t* out, size_t capacity);
void* emt_trade_create(const char* library, uint8_t client, const char* log_dir, EmtTradeCallback, void* context,
                       char* error, size_t error_size);
void emt_trade_destroy(void*);
// Return 0 on success, otherwise the counter's error code with text in `error`.
int emt_trade_login(void*, const char* ip, uint16_t port, const char* user, const char* password, bool udp,
                    const char* local_ip, char* error, size_t error_size);
// `kind` is InsertOrder or CancelOrder and `body` its SDK argument. Returns the
// counter id, or 0 with `code` set; code -9901 means the outcome is unknown.
uint64_t emt_trade_submit(void*, uint32_t kind, const void* body, int32_t* code, char* error, size_t error_size);
// `kind` is a query and `body` its request struct, if it has one.
int emt_trade_query(void*, uint32_t kind, const void* body, int32_t request);
}
