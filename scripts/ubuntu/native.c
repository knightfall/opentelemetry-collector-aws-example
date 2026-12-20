// Node's public net.Socket API does not expose SO_PEERCRED or sd_notify.
// Build this N-API bridge on the Linux release builder. Never compile on EC2.
#define _GNU_SOURCE
#include <node_api.h>
#include <sys/socket.h>
#include <sys/file.h>
#include <sys/un.h>
#include <unistd.h>
#include <string.h>
#include <stddef.h>
#include <stdlib.h>

static napi_value fail(napi_env env) {
  napi_throw_error(env, NULL, "Local service proof unavailable");
  return NULL;
}
static int descriptor(napi_env env, napi_callback_info info) {
  napi_value argv[1];
  size_t argc = 1;
  int32_t fd;
  if (napi_get_cb_info(env, info, &argc, argv, NULL, NULL) != napi_ok ||
      argc != 1 || napi_get_value_int32(env, argv[0], &fd) != napi_ok) return -1;
  return fd;
}
static napi_value peer(napi_env env, napi_callback_info info) {
  int fd = descriptor(env, info);
  struct ucred cred = {0};
  socklen_t length = sizeof(cred);
  if (fd < 0 || getsockopt(fd, SOL_SOCKET, SO_PEERCRED, &cred, &length) ||
      length != sizeof(cred) || cred.pid <= 0) return fail(env);
  napi_value result, pid, uid, gid;
  if (napi_create_object(env, &result) != napi_ok ||
      napi_create_int32(env, cred.pid, &pid) != napi_ok ||
      napi_create_uint32(env, cred.uid, &uid) != napi_ok ||
      napi_create_uint32(env, cred.gid, &gid) != napi_ok ||
      napi_set_named_property(env, result, "pid", pid) != napi_ok ||
      napi_set_named_property(env, result, "uid", uid) != napi_ok ||
      napi_set_named_property(env, result, "gid", gid) != napi_ok) return fail(env);
  return result;
}
static napi_value lock_fd(napi_env env, napi_callback_info info) {
  int fd = descriptor(env, info);
  if (fd < 0 || flock(fd, LOCK_EX | LOCK_NB)) return fail(env);
  return NULL; // Dropping the last descriptor releases the lock, including on crash.
}
static napi_value ready(napi_env env, napi_callback_info info) {
  (void)info;
  const char *path = getenv("NOTIFY_SOCKET");
  struct sockaddr_un address = {.sun_family = AF_UNIX};
  if (!path || (*path != '/' && *path != '@') || strlen(path) >= sizeof(address.sun_path)) return fail(env);
  size_t length = offsetof(struct sockaddr_un, sun_path) + strlen(path);
  memcpy(address.sun_path, path, strlen(path) + 1);
  if (*path == '@') address.sun_path[0] = '\0';
  else length++;
  int fd = socket(AF_UNIX, SOCK_DGRAM | SOCK_CLOEXEC, 0);
  if (fd < 0) return fail(env);
  ssize_t written = sendto(fd, "READY=1", 7, MSG_NOSIGNAL, (struct sockaddr*)&address, length);
  close(fd);
  if (written != 7) return fail(env);
  return NULL;
}
static napi_value init(napi_env env, napi_value exports) {
  napi_property_descriptor functions[] = {
    {.utf8name = "peer", .method = peer},
    {.utf8name = "lock", .method = lock_fd},
    {.utf8name = "ready", .method = ready}
  };
  if (napi_define_properties(env, exports, 3, functions) != napi_ok) return fail(env);
  return exports;
}
NAPI_MODULE(otel_host, init)
