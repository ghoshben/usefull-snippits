# @title 🚀 High-Speed Multi-Threaded Drive Copy
import os
import time
from concurrent.futures import ThreadPoolExecutor, as_completed
from google.colab import auth
from googleapiclient.discovery import build
from googleapiclient.errors import HttpError
from tqdm.notebook import tqdm

# ================= CONFIGURATION =================
SOURCE_FOLDER_ID = ''
DESTINATION_FOLDER_ID = ''

# Number of parallel workers
# Recommended: 10-15 for optimal speed without hitting rate limits
MAX_WORKERS = 4

# Retry settings
MAX_RETRIES = 5
INITIAL_BACKOFF = 2  # seconds
# =================================================

def authenticate_and_build_service():
    """Authenticate user and build Drive service."""
    if not os.path.exists('/content/drive_auth_check'):
        auth.authenticate_user()
        with open('/content/drive_auth_check', 'w') as f:
            f.write('auth')
    return build('drive', 'v3')

def list_all_files(service, source_id):
    """Retrieves ALL files from the source folder, handling pagination."""
    files = []
    page_token = None
    query = f"'{source_id}' in parents and trashed = false and mimeType != 'application/vnd.google-apps.folder'"

    print("🔍 Scanning source folder...")
    while True:
        try:
            results = service.files().list(
                q=query,
                fields="nextPageToken, files(id, name)",
                pageSize=1000,
                pageToken=page_token
            ).execute()

            items = results.get('files', [])
            files.extend(items)

            page_token = results.get('nextPageToken')
            if not page_token:
                break
        except HttpError as error:
            print(f"❌ Error listing files: {error}")
            return []

    print(f"📄 Found {len(files)} files to copy.")
    return files

def copy_single_file(file_item, dest_id):
    """
    Worker function - creates its own service instance for thread safety.
    Includes retry logic with exponential backoff.
    """
    service = build('drive', 'v3')  # Each thread gets its own service
    
    file_metadata = {
        'name': file_item['name'],
        'parents': [dest_id]
    }
    
    for attempt in range(MAX_RETRIES):
        try:
            service.files().copy(
                fileId=file_item['id'],
                body=file_metadata
            ).execute()
            return (True, file_item['name'])
            
        except HttpError as error:
            # Handle rate limiting with exponential backoff
            if error.resp.status == 403 or error.resp.status == 429:
                if attempt < MAX_RETRIES - 1:
                    wait_time = INITIAL_BACKOFF * (2 ** attempt)
                    time.sleep(wait_time)
                    continue
                else:
                    return (False, f"Rate Limit Exceeded after {MAX_RETRIES} retries")
            
            # Handle other HTTP errors
            return (False, f"HTTP Error {error.resp.status}: {str(error)}")
            
        except Exception as e:
            # Handle any other unexpected errors
            return (False, f"Unexpected error: {str(e)}")
    
    return (False, "Max retries exceeded")

def main():
    print("="*50)
    print("🚀 GOOGLE DRIVE MULTI-THREADED COPY TOOL")
    print("="*50)
    
    # 1. Setup
    service = authenticate_and_build_service()
    print("✅ Authentication successful\n")

    # 2. Get File List
    files_to_copy = list_all_files(service, SOURCE_FOLDER_ID)

    if not files_to_copy:
        print("⚠️  No files found to copy!")
        return

    print(f"\n🚀 Starting Multi-Threaded Copy with {MAX_WORKERS} threads...")
    print(f"⚙️  Max retries per file: {MAX_RETRIES}")
    print("-" * 50)

    # 3. Threaded Execution
    success_count = 0
    error_count = 0
    start_time = time.time()

    # Create a progress bar
    pbar = tqdm(total=len(files_to_copy), unit="files", desc="Copying")

    with ThreadPoolExecutor(max_workers=MAX_WORKERS) as executor:
        # Submit all tasks (removed 'service' parameter - each thread creates its own)
        futures = {
            executor.submit(copy_single_file, f, DESTINATION_FOLDER_ID): f 
            for f in files_to_copy
        }

        for future in as_completed(futures):
            try:
                success, message = future.result()

                if success:
                    success_count += 1
                else:
                    error_count += 1
                    # Print errors (except rate limit messages to reduce clutter)
                    if "Rate Limit" not in message:
                        tqdm.write(f"❌ {futures[future]['name']}: {message}")
            except Exception as e:
                error_count += 1
                tqdm.write(f"❌ Unexpected error: {str(e)}")

            pbar.update(1)

    pbar.close()

    # 4. Summary
    elapsed_time = time.time() - start_time
    
    print("\n" + "="*50)
    print("✅ PROCESS COMPLETE!")
    print("="*50)
    print(f"✓ Successful:     {success_count}")
    print(f"✗ Failed:         {error_count}")
    print(f"⏱  Time elapsed:   {elapsed_time:.2f} seconds")
    
    if success_count > 0:
        print(f"📊 Avg speed:      {elapsed_time/success_count:.2f} sec/file")
    
    print("="*50)

if __name__ == '__main__':
    main()
