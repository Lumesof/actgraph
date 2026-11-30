from google.cloud import storage
from typing import BinaryIO, Optional, List
import io

class GcsConnector:
    def __init__(self, *, credentials=None, bucket_name: str):
        self.client = storage.Client(credentials=credentials)
        self.bucket = self.client.bucket(bucket_name)

    def read(self, obj_path: str) -> BinaryIO:
        blob = self.bucket.blob(obj_path)
        buffer = io.BytesIO()
        blob.download_to_file(buffer)
        buffer.seek(0)
        return buffer

    def read_text(self, obj_path: str, encoding: str = "utf-8") -> Optional[str]:
        blob = self.bucket.blob(obj_path)
        if not blob.exists():
            return None
        return blob.download_as_text(encoding=encoding)

    def write(self, obj_path: str, file_like: BinaryIO):
        blob = self.bucket.blob(obj_path)
        file_like.seek(0)
        blob.upload_from_file(file_like)  # simple (non-composite) upload: md5 is set

    def write_text(self, obj_path: str, text: str, encoding: str = "utf-8"):
        blob = self.bucket.blob(obj_path)
        blob.upload_from_string(text, content_type="text/plain; charset=%s" % encoding)

    def delete(self, obj_path: str):
        blob = self.bucket.blob(obj_path)
        blob.delete()

    def exists(self, obj_path: str) -> bool:
        return self.bucket.blob(obj_path).exists()

    def stat(self, obj_path: str) -> Optional[dict]:
        """
        Returns dict with 'size' (int), 'md5_b64' (str) when available; None if not exists.
        Note: md5 is present for simple uploads; may be absent for composite objects.
        """
        blob = self.bucket.blob(obj_path)
        if not blob.exists():
            return None
        blob.reload()
        return {
            "size": int(blob.size) if blob.size is not None else None,
            "md5_b64": blob.md5_hash  # base64-md5 or None for composite
        }

    # -------- New helpers used by caslib (no raw client usage outside this class) --------
    def list_dirs(self, prefix: str = "") -> List[str]:
        """
        Return immediate child 'directory' names under prefix (no recursion).
        E.g., if prefix='repo-images', and there are objects under 'repo-images/<hash>/*',
        this returns ['<hash>', ...].
        """
        norm = prefix.strip("/")
        norm_slash = f"{norm}/" if norm else ""
        it = self.client.list_blobs(self.bucket, prefix=norm_slash, delimiter="/")
        # Materialize to populate it.prefixes
        list(it)
        dirs: List[str] = []
        for sub in it.prefixes:  # e.g. 'repo-images/<hash>/'
            name = sub[len(norm_slash):].strip("/")
            if name:
                dirs.append(name)
        return sorted(dirs)

    def list_files(self, prefix: str = "") -> List[str]:
        """
        Return immediate file names (no subdirectories) under 'prefix/'.
        """
        norm = prefix.strip("/")
        norm_slash = f"{norm}/" if norm else ""
        it = self.client.list_blobs(self.bucket, prefix=norm_slash, delimiter="/")
        files: List[str] = []
        for b in it:  # immediate children only when delimiter is set
            # b.name is full path; strip the prefix
            name = b.name[len(norm_slash):] if norm_slash else b.name
            if name and "/" not in name:
                files.append(name)
        return sorted(files)
