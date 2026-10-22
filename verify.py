
import urllib.request
import urllib.error
import gzip
import io

URL = "http://localhost:8080/index.html"

def test_server():
    print(f"Testing {URL}...")
    
    # 1. Test Gzip & Headers
    req = urllib.request.Request(URL, headers={"Accept-Encoding": "gzip"})
    try:
        with urllib.request.urlopen(req) as response:
            print(f"Status: {response.status}")
            headers = response.info()
            
            # Check Gzip
            content_encoding = headers.get("Content-Encoding", "")
            if "gzip" in content_encoding:
                print("✅ Gzip Enabled")
                # Decompress to verify content
                compressed_data = response.read()
                data = gzip.decompress(compressed_data)
                # print(f"Content: {data[:50]}...")
            else:
                print("❌ Gzip MISSING")
                data = response.read()

            etag = headers.get("ETag")
            last_modified = headers.get("Last-Modified")
            
            if etag:
                print(f"✅ ETag found: {etag}")
            else:
                print("❌ ETag MISSING")

            if last_modified:
                print(f"✅ Last-Modified found: {last_modified}")

    except Exception as e:
        print(f"❌ Request Failed: {e}")
        return

    # 2. Test Caching (304 Not Modified)
    if etag:
        print("\nTesting 304 Caching with ETag...")
        req_cache = urllib.request.Request(URL, headers={"If-None-Match": etag})
        try:
            with urllib.request.urlopen(req_cache) as response:
                print(f"❌ Expected 304 but got {response.status}")
        except urllib.error.HTTPError as e:
            if e.code == 304:
                print("✅ 304 Not Modified Received (Caching Works!)")
            else:
                print(f"❌ Failed Caching Test: {e}")

if __name__ == "__main__":
    test_server()
