#define NAPI_VERSION 10
#include <node_api.h>
#include <stdlib.h>
#include <string.h>

typedef struct Session Session;
extern Session *dx_start(const char *, size_t, napi_threadsafe_function);
extern void dx_stop(Session *);
extern napi_value dx_convert(napi_env, void *, bool *);
extern void dx_free_values(void *);

#define VALUE(call) \
    napi_value result; \
    return (call) == napi_ok ? result : NULL

napi_value dx_string(napi_env env, const char *s, size_t len) {
    VALUE(napi_create_string_utf8(env, s, len, &result));
}

napi_value dx_key(napi_env env, const char *s, size_t len) {
    VALUE(node_api_create_property_key_utf8(env, s, len, &result));
}

napi_value dx_number(napi_env env, double n) {
    VALUE(napi_create_double(env, n, &result));
}

napi_value dx_scalar(napi_env env, int value) {
    VALUE(value < 0 ? napi_get_null(env, &result) : napi_get_boolean(env, value, &result));
}

napi_value dx_object(napi_env env) {
    VALUE(napi_create_object(env, &result));
}

napi_value dx_array(napi_env env, size_t len) {
    VALUE(napi_create_array_with_length(env, len, &result));
}

// Define own data properties, including for wire names like "__proto__".
bool dx_define(napi_env env, napi_value obj, napi_value key, napi_value value) {
    napi_property_descriptor desc = {.name = key, .value = value, .attributes = napi_default_jsproperty};
    return napi_define_properties(env, obj, 1, &desc) == napi_ok;
}

bool dx_index(napi_env env, napi_value obj, uint32_t i, napi_value value) {
    return napi_set_element(env, obj, i, value) == napi_ok;
}

static void free_values(napi_env env, void *data, void *owner) {
    dx_free_values(owner);
}

napi_value dx_floats(napi_env env, double *data, size_t len, void *owner) {
    napi_value buffer;
    size_t bytes = len * sizeof(double);
    if (owner) {
        if (napi_create_external_arraybuffer(env, data, bytes, free_values, owner, &buffer) != napi_ok) {
            dx_free_values(owner);
            return NULL;
        }
    } else {
        void *dest;
        if (napi_create_arraybuffer(env, bytes, &dest, &buffer) != napi_ok) return NULL;
        if (bytes) memcpy(dest, data, bytes);
    }
    VALUE(napi_create_typedarray(env, napi_float64_array, len, buffer, 0, &result));
}

bool dx_enqueue(napi_threadsafe_function queue, void *data) {
    return napi_call_threadsafe_function(queue, data, napi_tsfn_nonblocking) == napi_ok;
}

void dx_release(napi_threadsafe_function queue) {
    napi_release_threadsafe_function(queue, napi_tsfn_release);
}

static void deliver(napi_env env, napi_value callback, void *context, void *data) {
    bool error = false;
    napi_value value = dx_convert(env, data, &error);
    if (!env || !callback) return;
    napi_value receiver, args[2] = {NULL, NULL};
    if (napi_get_undefined(env, &receiver) != napi_ok) return;
    if (!value) {
        value = dx_string(env, "Node-API conversion failed", NAPI_AUTO_LENGTH);
        error = true;
        if (!value) return;
    }
    args[0] = error ? value : receiver;
    args[1] = error ? receiver : value;
    napi_call_function(env, receiver, callback, 2, args, NULL);
}

typedef struct { Session *session; } Handle;

static void cleanup(void *data) {
    Handle *handle = data;
    if (handle->session) {
        dx_stop(handle->session);
        handle->session = NULL;
    }
}

static void stop(napi_env env, Handle *handle) {
    if (handle->session) {
        napi_remove_env_cleanup_hook(env, cleanup, handle);
        cleanup(handle);
    }
}

static void finalize(napi_env env, void *data, void *hint) {
    stop(env, data);
    free(data);
}

static napi_value close_feed(napi_env env, napi_callback_info info) {
    void *data;
    if (napi_get_cb_info(env, info, NULL, NULL, NULL, &data) == napi_ok) stop(env, data);
    return NULL;
}

static napi_value open_feed(napi_env env, napi_callback_info info) {
    napi_value args[2], close, name;
    napi_threadsafe_function queue;
    size_t argc = 2, len;
    if (napi_get_cb_info(env, info, &argc, args, NULL, NULL) != napi_ok || argc != 2 ||
        napi_get_value_string_utf8(env, args[0], NULL, 0, &len) != napi_ok) goto invalid;
    char *json = malloc(len + 1);
    Handle *handle = calloc(1, sizeof(Handle));
    name = dx_string(env, "dxlink:feed", NAPI_AUTO_LENGTH);
    // Rust limits outstanding packets. The JS thread can cancel a full queue synchronously.
    if (!json || !handle || !name ||
        napi_get_value_string_utf8(env, args[0], json, len + 1, &len) != napi_ok ||
        napi_create_threadsafe_function(env, args[1], NULL, name, 0, 1, NULL, NULL,
                                        NULL, deliver, &queue) != napi_ok) goto fail;
    handle->session = dx_start(json, len, queue);
    if (!handle->session) goto fail;
    if (napi_add_env_cleanup_hook(env, cleanup, handle) != napi_ok) {
        cleanup(handle);
        goto fail;
    }
    if (napi_create_function(env, "close", NAPI_AUTO_LENGTH, close_feed, handle, &close) != napi_ok ||
        napi_add_finalizer(env, close, handle, finalize, NULL, NULL) != napi_ok) {
        stop(env, handle);
        goto fail;
    }
    free(json);
    return close;
fail:
    free(json);
    free(handle);
invalid:
    napi_throw_error(env, NULL, "Cannot start feed. Check the options and callback.");
    return NULL;
}

NAPI_MODULE_INIT() {
    VALUE(napi_create_function(env, "openFeed", NAPI_AUTO_LENGTH, open_feed, NULL, &result));
}
