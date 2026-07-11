// http_downloader.js
mergeInto(LibraryManager.library, {
    $jsHTTPRequests: new Map(),

     $HTTPDownloader: function(url, socketId) {
        this.url = url;
        this.socketId = socketId;
        this.chunks = [];
        this.currentChunk = null;
        this.currentOffset = 0;
        this.isCompleted = false;
        this.isFailed = false;
        this.totalSize = -1;
        this.loadedSize = 0; // Accumulate real network progress here for display in the game!
        
        //Controller for canceling fetch
        this.controller = new AbortController();

        this.start = async function() {
            try {
                if (!this.url.startsWith('http://') && !this.url.startsWith('https://')) {                    
					console.log(`[${new Date().toLocaleTimeString()}] %c[http_downloader.js] Unsupported protocol. URL must start with http:// or https://. Got:  ${this.url}`, "color: #FF0000; font-weight: bold;");					
                }

                if (_JS_HTTP_IsDebugEnabled()) console.log("[http_downloader.js] Starting fetch for socket " + this.socketId + " (" + this.url + ")");
                
                // Pass signal in the fetch options so the browser knows who can cancel it
                const response = await fetch(this.url, { signal: this.controller.signal });
                
                if (!response.ok) {
                    throw new Error("[http_downloader.js] HTTP error! Status: " + response.status);
                }
                
                // --- SMART VITE / SPA FALLBACK FUSE ---
                const contentType = response.headers.get('content-type') || '';
                const lowerUrl = this.url.toLowerCase();

                // Case 1: We request a BINARY (bsp, md3, wav...), and the server sends us text/html
                if (!lowerUrl.endsWith('.txt') && contentType.includes('text/html')) {                    
					console.log(`[${new Date().toLocaleTimeString()}] %c[http_downloader.js] Error! Server returned HTML page instead of binary file: ${this.url}  file don't exist on FastDL server`, "color: #FF0000; font-weight: bold;");					
                    this.isFailed = true; 
                }

                // Case 2: We request a legal TEXT file (.txt), but Vite still replaces it with its HTML
                if (lowerUrl.endsWith('.txt') && contentType.includes('text/html')) {
					// To check the contents of a .txt file for HTML tags, we need to read a portion of the response
					// Clone the response to avoid messing up the main data reading thread if it's a real .txt file
                    const cloneResponse = response.clone();
                    const textSample = await cloneResponse.text();
                    const lowerText = textSample.toLowerCase();

                    if (lowerText.includes('<!doctype html') || lowerText.includes('<html')) {                        
						console.log(`[${new Date().toLocaleTimeString()}] %c[http_downloader.js] Error! Server returned HTML page instead of TXT file: ${this.url}  file don't exist on FastDL server`, "color: #FF0000; font-weight: bold;");					
						this.isFailed = true;
                    }
                }
                // --------------------------------------------------
                

                this.totalSize = parseInt(response.headers.get('content-length') || '0', 10);
                const reader = response.body.getReader();

                while (true) {
                    const { done, value } = await reader.read();
                    if (value) {
                        this.chunks.push(value);
                        this.loadedSize += value.length; // Smoothly increase the byte counter as chunks are downloaded!
                    }
                    if (done) {
                        this.isCompleted = true;
                        if (_JS_HTTP_IsDebugEnabled()) console.log("[http_downloader.js] Network download completed for socket " + this.socketId);
                        break;
                    }
                }
            } catch (error) {
                // If we cancel the request ourselves via abort(), fetch will throw an error named "AbortError".
                if (error.name === 'AbortError') {
                    console.log("[http_downloader.js] Fetch successfully aborted for socket " + this.socketId);
                } else {
                    console.error("[http_downloader.js] [ERROR] Download failed on socket " + this.socketId + ":", error.message);
                    this.isFailed = true;
                }
            }
        }.bind(this);
        
        this.getBytes = function(bufferPtr, maxBytes) {
            if (this.chunks.length === 0 && !this.currentChunk) return 0;
            
            if (!this.currentChunk || this.currentOffset >= this.currentChunk.length) {
                if (this.chunks.length === 0) return 0;
                this.currentChunk = this.chunks.shift();
                this.currentOffset = 0;
            }
            
            const bytesRemaining = this.currentChunk.length - this.currentOffset;
            const bytesToCopy = Math.min(maxBytes, bytesRemaining);
            const slice = this.currentChunk.subarray(this.currentOffset, this.currentOffset + bytesToCopy);
            
            HEAPU8.set(slice, bufferPtr); 
            
            this.currentOffset += bytesToCopy;
            return bytesToCopy;
        }.bind(this);
    },

    // Add __deps so Emscripten knows these functions depend on helpers!
    js_http_init__deps: ['$jsHTTPRequests', '$HTTPDownloader', 'JS_HTTP_IsDebugEnabled'],
    js_http_init: function(urlPtr, socketId) {
        const url = UTF8ToString(urlPtr);
        if (_JS_HTTP_IsDebugEnabled()) console.log("[http_downloader.js] Initializing JS Downloader for socket " + socketId);
        if (_JS_HTTP_IsDebugEnabled()) console.log("[http_downloader.js] Target URL: " + url);
        
        const downloader = new HTTPDownloader(url, socketId);
        jsHTTPRequests.set(socketId, downloader);
        downloader.start();
    },

    js_http_get_bytes__deps: ['$jsHTTPRequests'],
    js_http_get_bytes: function(socketId, bufferPtr, maxBytes) {
        const downloader = jsHTTPRequests.get(socketId);
        return downloader ? downloader.getBytes(bufferPtr, maxBytes) : -1;
    },

    js_http_get_total_size__deps: ['$jsHTTPRequests'],
    js_http_get_total_size: function(socketId) {
        const downloader = jsHTTPRequests.get(socketId);
        return downloader ? downloader.totalSize : -1;		
    },

    // Info for xash3d -  returns the number of bytes actually downloaded from the http(s) network
    js_http_get_loaded_size__deps: ['$jsHTTPRequests'],
    js_http_get_loaded_size: function(socketId) {
        const downloader = jsHTTPRequests.get(socketId);
        return downloader ? downloader.loadedSize : 0;
    },

    js_http_is_completed__deps: ['$jsHTTPRequests'],
    js_http_is_completed: function(socketId) {
        const downloader = jsHTTPRequests.get(socketId);
        if (!downloader) return false;
        const currentChunkRead = !downloader.currentChunk || (downloader.currentOffset >= downloader.currentChunk.length);
        return downloader.isCompleted && downloader.chunks.length === 0 && currentChunkRead;
    },

    js_http_is_failed__deps: ['$jsHTTPRequests'],
    js_http_is_failed: function(socketId) {
        const downloader = jsHTTPRequests.get(socketId);
        return downloader ? downloader.isFailed : true;
    },

    js_http_free__deps: ['$jsHTTPRequests', 'JS_HTTP_IsDebugEnabled'],
    js_http_free: function(socketId) {
        if (jsHTTPRequests.has(socketId)) {
            const downloader = jsHTTPRequests.get(socketId);
            if (_JS_HTTP_IsDebugEnabled()) console.log("[http_downloader.js] Freeing resources for socket " + socketId);
            if (downloader && !downloader.isCompleted) {
                downloader.controller.abort();
            }
            jsHTTPRequests.delete(socketId);
        }
    },
	
	
	// The finalization function is called after all resources have been downloaded to save the data in IndexedDB.
	js_http_sync_fs__deps: ['JS_HTTP_IsDebugEnabled'],
    js_http_sync_fs: function() {
        if (typeof FS !== 'undefined' && FS.syncfs) {
            if (_JS_HTTP_IsDebugEnabled()) console.log("[http_downloader.js] Queue is empty. Scheduling FS.syncfs in 1 second...");
            
            setTimeout(function() {
                if (_JS_HTTP_IsDebugEnabled()) console.log("[http_downloader.js] Executing delayed FS.syncfs now...");
                FS.syncfs(false, function (err) {
                    if (err) console.error("[http_downloader.js] FS.syncfs Error: ", err);
                    else console.log(`[${new Date().toLocaleTimeString()}] %c[http_downloader.js] FS.syncfs Successful! Files saved to IndexedDB.`, "color: #008000; font-weight: bold;");
                });
            }, 1000); // Delay 1000 ms (1 second)
        }
    }
	
	
});