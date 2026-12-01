import io
import json
import os
import re
import time
from datetime import datetime, timezone

from google.auth.transport.requests import Request
from google.oauth2.credentials import Credentials
from googleapiclient.discovery import build
from googleapiclient.errors import HttpError, ResumableUploadError
from googleapiclient.http import MediaIoBaseUpload

# ==============================================================================
# CONFIGURATION
# ==============================================================================
VAULT_SHEET_NAME = "JEE Lecture Video Links Vault"
VAULT_TAB_NAME = "Vault"

# Steady daily cap per subject (1 per subject = up to 3/day; raise only for catch-up)
MAX_PER_SUBJECT = 9999
CHUNK_SIZE = 10 * 1024 * 1024

SCOPES = [
    "https://www.googleapis.com/auth/drive.readonly",
    "https://www.googleapis.com/auth/youtube",
    "https://www.googleapis.com/auth/spreadsheets",
]

SUBJECT_ROOT_MAP = {
    "PhY⚛️": ("Physics", None),
    "Math📐": ("Math", None),
    "CheM🧪": (
        "Chemistry",
        {
            "Oc⚗️": "Chemistry - OC",
            "Physical🧑‍🔬": "Chemistry - PC",
            "IoC🥼": "Chemistry - IOC",
        },
    ),
}


class UploadLimitReachedError(Exception):
    """Raised when YouTube rejects uploads due to account/API upload limits."""


class DriveStreamReader(io.RawIOBase):
    """Streams Drive files in 10 MB byte-ranges directly between Google servers."""

    def __init__(self, drive_service, file_id, file_size):
        self.drive_service = drive_service
        self.file_id = file_id
        self.file_size = int(file_size)
        self.pos = 0
        self.buffer = b""

    def readable(self):
        return True

    def seekable(self):
        return True

    def tell(self):
        return self.pos

    def seek(self, offset, whence=io.SEEK_SET):
        if whence == io.SEEK_SET:
            new_pos = offset
        elif whence == io.SEEK_CUR:
            new_pos = self.pos + offset
        elif whence == io.SEEK_END:
            new_pos = self.file_size + offset
        else:
            raise ValueError("Invalid whence")

        if new_pos != self.pos:
            self.pos = max(0, min(new_pos, self.file_size))
            self.buffer = b""
        return self.pos

    def read(self, size=-1):
        if self.pos >= self.file_size:
            return b""
        if size is None or size < 0:
            size = self.file_size - self.pos

        while len(self.buffer) < size and (self.pos + len(self.buffer)) < self.file_size:
            start = self.pos + len(self.buffer)
            end = min(start + CHUNK_SIZE - 1, self.file_size - 1)
            req = self.drive_service.files().get_media(fileId=self.file_id)
            req.headers["Range"] = f"bytes={start}-{end}"
            self.buffer += req.execute()

        out = self.buffer[:size]
        self.buffer = self.buffer[size:]
        self.pos += len(out)
        return out


def authenticate_yt():
    token_info = json.loads(os.environ["YT_TOKEN"])
    creds = Credentials.from_authorized_user_info(token_info, SCOPES)

    if not creds.valid:
        if creds.expired and creds.refresh_token:
            creds.refresh(Request())
        else:
            raise RuntimeError("Token expired or invalid. Update YT_TOKEN secret.")

    return (
        build("drive", "v3", credentials=creds),
        build("youtube", "v3", credentials=creds),
        build("sheets", "v4", credentials=creds),
    )


def find_vault_sheet_id(drive):
    res = drive.files().list(
        q=f"name = '{VAULT_SHEET_NAME}' and mimeType = 'application/vnd.google-apps.spreadsheet' and trashed = false",
        fields="files(id, name)",
        includeItemsFromAllDrives=True,
        supportsAllDrives=True,
    ).execute()
    files = res.get("files", [])
    if not files:
        raise FileNotFoundError(
            f"Could not find '{VAULT_SHEET_NAME}'. Make sure it is shared with the upload account."
        )
    return files[0]["id"]


def get_existing_entries(sheets, sheet_id):
    res = sheets.spreadsheets().values().get(
        spreadsheetId=sheet_id,
        range=f"{VAULT_TAB_NAME}!A2:C",
    ).execute()
    existing = set()
    for row in res.get("values", []):
        if len(row) >= 3:
            existing.add((row[0].strip(), row[1].strip(), row[2].strip()))
    return existing


def natural_sort_key(text):
    return [int(part) if part.isdigit() else part.lower() for part in re.split(r"(\d+)", text)]


def clean_chapter_name(folder_name):
    return re.sub(r"^\d+[a-zA-Z]?\.\s*", "", folder_name).strip()


def parse_lecture_info(filename):
    stem = os.path.splitext(filename)[0].strip()
    part_match = re.search(r"\bpart\s*(\d+)\b", stem, re.IGNORECASE)
    part_num = int(part_match.group(1)) if part_match else 0
    part_suffix = f" (Part {part_match.group(1)})" if part_match else ""

    stem_no_part = re.sub(r"\(?\bpart\s*\d+\b\)?", "", stem, flags=re.IGNORECASE).strip()
    nums = re.findall(r"\d+", stem_no_part)
    lec_num_int = int(nums[-1]) if nums else 1
    lec_num_str = str(lec_num_int).zfill(2)
    return (lec_num_int, part_num), lec_num_str, part_suffix


def list_subfolders(drive, parent_id):
    res = drive.files().list(
        q=f"'{parent_id}' in parents and mimeType = 'application/vnd.google-apps.folder' and trashed = false",
        fields="files(id, name)",
        includeItemsFromAllDrives=True,
        supportsAllDrives=True,
    ).execute()
    folders = res.get("files", [])
    folders.sort(key=lambda f: natural_sort_key(f["name"]))
    return folders


def list_mp4s(drive, folder_id):
    res = drive.files().list(
        q=f"'{folder_id}' in parents and mimeType = 'video/mp4' and trashed = false",
        fields="files(id, name, size)",
        includeItemsFromAllDrives=True,
        supportsAllDrives=True,
    ).execute()
    files = res.get("files", [])
    files.sort(key=lambda f: parse_lecture_info(f["name"])[0])
    return files


def discover_pending_by_subject(drive, existing_keys):
    root_res = drive.files().list(
        q="sharedWithMe = true and mimeType = 'application/vnd.google-apps.folder' and trashed = false",
        fields="files(id, name)",
    ).execute()
    shared_roots = {f["name"]: f["id"] for f in root_res.get("files", [])}

    queues = {"Physics": [], "Chemistry": [], "Math": []}

    for root_name, (bucket, sub_map) in SUBJECT_ROOT_MAP.items():
        root_id = shared_roots.get(root_name)
        if not root_id:
            print(f"Warning: Shared folder '{root_name}' not found in Drive.")
            continue

        target_folders = []
        if sub_map is None:
            target_folders.append((bucket, root_name, root_id))
        else:
            for sub in list_subfolders(drive, root_id):
                if sub["name"] in sub_map:
                    target_folders.append((sub_map[sub["name"]], f"{root_name}/{sub['name']}", sub["id"]))

        for exact_subject, subj_path, subj_folder_id in target_folders:
            for chap_folder in list_subfolders(drive, subj_folder_id):
                clean_chap = clean_chapter_name(chap_folder["name"])
                drive_folder_path = f"{subj_path}/{chap_folder['name']}"
                for mp4 in list_mp4s(drive, chap_folder["id"]):
                    _, lec_no, part_suffix = parse_lecture_info(mp4["name"])
                    dedup_key = (exact_subject, clean_chap, f"{lec_no}{part_suffix}")
                    if dedup_key not in existing_keys:
                        queues[bucket].append({
                            "subject": exact_subject,
                            "chapter": clean_chap,
                            "lec_no": f"{lec_no}{part_suffix}",
                            "drive_path": drive_folder_path,
                            "file": mp4,
                        })
    return queues


def build_video_layout(item):
    title = f"{item['subject']} | {item['chapter']} | Lec {item['lec_no']}"[:100]
    summary = (
        f"This lecture covers {item['chapter']} ({item['subject']}, Lecture {item['lec_no']}), "
        f"sourced sequentially from Google Drive folder '{item['drive_path']}'."
    )
    description = (
        f"=== Lecture Details ===\n"
        f"Subject: {item['subject']}\n"
        f"Chapter: {item['chapter']}\n"
        f"Lecture: {item['lec_no']}\n"
        f"Drive Folder: {item['drive_path']}\n"
        f"Source File: {item['file']['name']}\n"
        f"Audio Language: Hindi (hi)\n\n"
        f"=== Overview ===\n"
        f"{summary}"
    )
    return title, description


def is_upload_limit_error(err):
    text = str(err)
    return "uploadLimitExceeded" in text or "exceeded the number of videos they may upload" in text


def upload_to_youtube(youtube, drive, item):
    mp4 = item["file"]
    title, description = build_video_layout(item)

    stream = DriveStreamReader(drive, mp4["id"], int(mp4["size"]))
    media = MediaIoBaseUpload(stream, mimetype="video/mp4", chunksize=CHUNK_SIZE, resumable=True)

    body = {
        "snippet": {
            "title": title,
            "description": description,
            "categoryId": "27",
            "defaultAudioLanguage": "hi",
        },
        "status": {
            "privacyStatus": "public",
            "selfDeclaredMadeForKids": False,
        },
    }

    req = youtube.videos().insert(part="snippet,status", body=body, media_body=media)
    response = None
    retries = 0
    while response is None:
        try:
            status, response = req.next_chunk()
            if status:
                print(f"  [{title}] {int(status.progress() * 100)}%")
            retries = 0
        except ResumableUploadError as e:
            if is_upload_limit_error(e):
                raise UploadLimitReachedError("YouTube upload limit reached for this account/period.") from e
            raise
        except HttpError as e:
            if is_upload_limit_error(e):
                raise UploadLimitReachedError("YouTube upload limit reached for this account/period.") from e
            if e.resp.status in [500, 502, 503, 504] and retries < 5:
                retries += 1
                time.sleep(2 ** retries)
            else:
                raise
    return response["id"], title


def get_or_create_chapter_playlist(youtube, playlist_cache, item):
    playlist_title = f"{item['subject']} | {item['chapter']}"[:150]
    if playlist_title in playlist_cache:
        return playlist_cache[playlist_title]

    next_page_token = None
    while True:
        res = youtube.playlists().list(
            part="snippet",
            mine=True,
            maxResults=50,
            pageToken=next_page_token,
        ).execute()
        for pl in res.get("items", []):
            existing_title = pl.get("snippet", {}).get("title", "")
            if existing_title == playlist_title:
                playlist_cache[playlist_title] = pl["id"]
                return pl["id"]
        next_page_token = res.get("nextPageToken")
        if not next_page_token:
            break

    created = youtube.playlists().insert(
        part="snippet,status",
        body={
            "snippet": {
                "title": playlist_title,
                "description": (
                    f"Sequential JEE lecture playlist for {item['chapter']} ({item['subject']}).\n"
                    f"Source Drive Folder: {item['drive_path']}"
                ),
            },
            "status": {
                "privacyStatus": "public",
            },
        },
    ).execute()
    playlist_cache[playlist_title] = created["id"]
    return created["id"]


def add_video_to_playlist(youtube, playlist_id, video_id, max_attempts=5):
    for attempt in range(max_attempts):
        try:
            youtube.playlistItems().insert(
                part="snippet",
                body={
                    "snippet": {
                        "playlistId": playlist_id,
                        "resourceId": {
                            "kind": "youtube#video",
                            "videoId": video_id,
                        },
                    }
                },
            ).execute()
            return True
        except HttpError as e:
            if e.resp.status in [409, 500, 502, 503, 504] and attempt < max_attempts - 1:
                wait_sec = 3 * (attempt + 1)
                print(f"  Playlist insert busy (HTTP {e.resp.status}), retrying in {wait_sec}s...")
                time.sleep(wait_sec)
            else:
                print(f"  Warning: Could not add video {video_id} to playlist {playlist_id}: {e}")
                return False


def append_to_vault(sheets, sheet_id, item, video_id):
    yt_url = f"https://www.youtube.com/watch?v={video_id}"
    iso_now = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
    row = [[
        item["subject"],
        item["chapter"],
        item["lec_no"],
        yt_url,
        "Public",
        iso_now,
        item["file"]["name"],
    ]]
    sheets.spreadsheets().values().append(
        spreadsheetId=sheet_id,
        range=f"{VAULT_TAB_NAME}!A:G",
        valueInputOption="USER_ENTERED",
        body={"values": row},
    ).execute()
    return yt_url


if __name__ == "__main__":
    drive, youtube, sheets = authenticate_yt()
    vault_id = find_vault_sheet_id(drive)
    existing = get_existing_entries(sheets, vault_id)
    queues = discover_pending_by_subject(drive, existing)
    playlist_cache = {}

    limit_hit = False
    for subject_bucket in ["Physics", "Chemistry", "Math"]:
        if limit_hit:
            break

        batch = queues[subject_bucket][:MAX_PER_SUBJECT]
        if not batch:
            print(f"\n[{subject_bucket}] No pending lectures to upload.")
            continue

        for item in batch:
            print(f"\nUploading [{subject_bucket}]: {item['file']['name']}")
            try:
                vid_id, yt_title = upload_to_youtube(youtube, drive, item)
            except UploadLimitReachedError as e:
                print(f"\nStopping run: {e} Remaining pending items will resume automatically on the next run.")
                limit_hit = True
                break

            playlist_id = get_or_create_chapter_playlist(youtube, playlist_cache, item)
            add_video_to_playlist(youtube, playlist_id, vid_id)

            url = append_to_vault(sheets, vault_id, item, vid_id)
            print(f"Logged to Vault -> {yt_title} | {url}")
            
