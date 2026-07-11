// net_http_js_bridge.c
#include <emscripten.h>

// Declare JS functions from http_downloader.js as external symbols
extern void js_http_init( const char *url, int socketId );
extern int  js_http_get_bytes( int socketId, char *buffer, int maxBytes );
extern int  js_http_get_total_size( int socketId );
extern int  js_http_get_loaded_size( int socketId ); // Progress function
extern int  js_http_is_completed( int socketId );
extern int  js_http_is_failed( int socketId );
extern void js_http_free( int socketId );
extern void js_http_sync_fs( void ); 
extern qboolean dev_console_messages;

// Wrappers for the main net_http_xash.c engine
void JS_HTTP_Init( const char *url, int socketId ) {
    js_http_init(url, socketId);
}

int JS_HTTP_GetBytes( int socketId, char *buffer, int maxBytes ) {
    return js_http_get_bytes(socketId, buffer, maxBytes);
}

int JS_HTTP_GetTotalSize( int socketId ) {
    return js_http_get_total_size(socketId);
}


int JS_HTTP_GetLoadedSize( int socketId ) {
    return js_http_get_loaded_size(socketId);
}

int JS_HTTP_IsCompleted( int socketId ) {
    return js_http_is_completed(socketId);
}

int JS_HTTP_IsFailed( int socketId ) {
    return js_http_is_failed(socketId);
}

void JS_HTTP_Free( int socketId ) {
    js_http_free(socketId);
}

void JS_HTTP_SyncFS( void ) {
    js_http_sync_fs();
}

EMSCRIPTEN_KEEPALIVE int JS_HTTP_IsDebugEnabled( void ) {
    return dev_console_messages ? 1 : 0;
}
