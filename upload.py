import io
import json
import os
import re
import time
from datetime import datetime, timezone

from google.auth.transport.requests import Request
from google.oauth2.credentials import Credentials
from googleapiclient.discovery import build
from googleapiclient.errors import HttpError
from googleapiclient.http import MediaIoBaseUpload

# ==============================================================================
# CONFIGURATION (Update ACTIVE_CHAPTERS whenever you start a new chapter)
# ==============================================================================
VAULT_SHEET_NAME = "JEE Lecture Video Links Vault"
VAULT_TAB_NAME = "Vault"

ACTIVE_CHAPTERS = {
    "Physics": ["14. Electric Potential"],
    "Chemistry": ["3. Isomerism"],
    "Math": ["16. Limits, Continuity"],
}

MAX_PER_SUBJECT = 100
CHUNK_SIZE = 10 * 1024 * 1024

SCOPES = [
    "https://www.googleapis.com/auth/drive.readonly",
    "https://www.googleapis.com/auth/youtube.upload",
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
        raise FileNotFoundError(f"Could not find '{VAULT_SHEET_NAME}'. Make sure it is shared with Yt.")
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


def clean_chapter_name(folder_name):
    return re.sub(r"^\d+[a-zA-Z]?\.\s*", "", folder_name).strip()


def parse_lecture_info(filename):
    stem = os.path.splitext(filename)[0].strip()
    part_match = re.search(r"\bpart\s*(\d+)\b", stem, re.IGNORECASE)
    part_suffix = f" (Part {part_match.group(1)})" if part_match else ""

    stem_no_part = re.sub(r"\(?\bpart\s*\d+\b\)?", "", stem, flags=re.IGNORECASE).strip()
    nums = re.findall(r"\d+", stem_no_part)
    lec_num = nums[-1].zfill(2) if nums else "01"
    return lec_num, part_suffix


def list_subfolders(drive, parent_id):
    res = drive.files().list(
        q=f"'{parent_id}' in parents and mimeType = 'application/vnd.google-apps.folder' and trashed = false",
        fields="files(id, name)",
        includeItemsFromAllDrives=True,
        supportsAllDrives=True,
    ).execute()
    return res.get("files", [])


def list_mp4s(drive, folder_id):
    res = drive.files().list(
        q=f"'{folder_id}' in parents and mimeType = 'video/mp4' and trashed = false",
        fields="files(id, name, size)",
        includeItemsFromAllDrives=True,
        supportsAllDrives=True,
    ).execute()
    files = res.get("files", [])
    files.sort(key=lambda f: parse_lecture_info(f["name"]))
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
            print(f"Warning: Shared folder '{root_name}' not found in Yt Drive.")
            continue

        target_folders = []
        if sub_map is None:
            target_folders.append((bucket, root_id))
        else:
            for sub in list_subfolders(drive, root_id):
                if sub["name"] in sub_map:
                    target_folders.append((sub_map[sub["name"]], sub["id"]))

        active_list = ACTIVE_CHAPTERS.get(bucket, [])
        for exact_subject, subj_folder_id in target_folders:
            for chap_folder in list_subfolders(drive, subj_folder_id):
                if chap_folder["name"] not in active_list:
                    continue
                clean_chap = clean_chapter_name(chap_folder["name"])
                for mp4 in list_mp4s(drive, chap_folder["id"]):
                    lec_no, part_suffix = parse_lecture_info(mp4["name"])
                    dedup_key = (exact_subject, clean_chap, f"{lec_no}{part_suffix}")
                    if dedup_key not in existing_keys:
                        queues[bucket].append({
                            "subject": exact_subject,
                            "chapter": clean_chap,
                            "lec_no": f"{lec_no}{part_suffix}",
                            "file": mp4,
                        })
    return queues


def upload_to_youtube(youtube, drive, item):
    mp4 = item["file"]
    title = f"{item['subject']} | {item['chapter']} | Lec {item['lec_no']}"[:100]

    stream = DriveStreamReader(drive, mp4["id"], int(mp4["size"]))
    media = MediaIoBaseUpload(stream, mimetype="video/mp4", chunksize=CHUNK_SIZE, resumable=True)

    body = {
        "snippet": {
            "title": title,
            "description": f"{item['subject']} - {item['chapter']} (Lecture {item['lec_no']})",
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
        except HttpError as e:
            if e.resp.status in [500, 502, 503, 504] and retries < 5:
                retries += 1
                time.sleep(2 ** retries)
            else:
                raise
    return response["id"], title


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

    for subject_bucket in ["Physics", "Chemistry", "Math"]:
        batch = queues[subject_bucket][:MAX_PER_SUBJECT]
        if not batch:
            print(f"\n[{subject_bucket}] No pending active lectures to upload.")
            continue

        for item in batch:
            print(f"\nUploading [{subject_bucket}]: {item['file']['name']}")
            vid_id, yt_title = upload_to_youtube(youtube, drive, item)
            url = append_to_vault(sheets, vault_id, item, vid_id)
            print(f"Logged to Vault -> {yt_title} | {url}")
