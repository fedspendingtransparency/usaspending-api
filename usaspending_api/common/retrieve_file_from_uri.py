import io
import os
import tempfile
import urllib
import urllib.request
from shutil import copyfile, copyfileobj
from typing import IO, BinaryIO

import boto3
import requests
from django.conf import settings

VALID_SCHEMES = ("http", "https", "s3", "file", "")
SCHEMA_HELP_TEXT = (
    "Internet RFC on Relative Uniform Resource Locators "
    + "Format: scheme://netloc/path;parameters?query#fragment "
    + "List of supported schemes: "
    + ", ".join(["{}://".format(s) for s in VALID_SCHEMES if s])
)


class SpooledTempFileIOBase(tempfile.SpooledTemporaryFile, io.IOBase):
    """Improving the current implementation of standard library's
    SpooledTemporaryFile class so that it mimics IOBase abstract. This is a
    documented issue (https://bugs.python.org/issue26175) and has an open PR
    (https://github.com/python/cpython/pull/3249) to fix the issue.

    Inheriting the two classes and adding a few functions gets this class
    _close_ to what is needs to be. If future issues appear it might be better
    to bite the bullet and only use tempfile.NamedTemporaryFile()
    """

    def readable(self) -> bool:
        return self._file.readable()

    def readinto(self, b: bytearray) -> int | None:
        return self._file.readinto(b)

    def writable(self) -> bool:
        return self._file.writable()

    def seekable(self) -> bool:
        return self._file.seekable()

    def seek(self, *args: int) -> int:
        return self._file.seek(*args)

    def truncate(self, size: int | None = None) -> int:
        if size is None:
            return self._file.truncate()

        if size > self._max_size:
            self.rollover()
        return self._file.truncate(size)


class RetrieveFileFromUri:
    def __init__(self, ruri: str) -> None:
        self.ruri = ruri  # Relative Uniform Resource Locator
        self.parsed_url_obj = urllib.parse.urlparse(ruri)
        if self.parsed_url_obj.scheme not in VALID_SCHEMES:
            msg = "Scheme '{}' isn't supported. Try one of these: {}"
            raise NotImplementedError(msg.format(self.parsed_url_obj.scheme, VALID_SCHEMES))

    def get_file_object(self, text: bool = False) -> IO:
        """
        return a file object (aka file handler) to either:
            the local file,
            a temporary file that was loaded from the pulled external file
        Recommendation is to use this method as a context manager
        """
        if self.parsed_url_obj.scheme == "s3":
            return self._handle_s3(text)
        elif self.parsed_url_obj.scheme.startswith("http"):
            return self._handle_http(text)
        elif self.parsed_url_obj.scheme in ("file", ""):
            return self._handle_file(text)
        else:
            raise NotImplementedError("No handler for scheme: {}!".format(self.parsed_url_obj.scheme))

    def copy(self, dest_file_path: str) -> None:
        """
        create a copy of the file and place at "dest_file_path" which
        currently must be a file system path (not s3 or http).
        """
        if self.parsed_url_obj.scheme == "s3":
            file_path = self.parsed_url_obj.path[1:]  # remove leading '/' character
            boto3_s3 = boto3.resource("s3", region_name=settings.USASPENDING_AWS_REGION)
            s3_bucket = boto3_s3.Bucket(self.parsed_url_obj.netloc)
            s3_bucket.download_file(file_path, dest_file_path)
        elif self.parsed_url_obj.scheme.startswith("http"):
            urllib.request.urlretrieve(self.ruri, dest_file_path)
        elif self.parsed_url_obj.scheme in ("file", ""):
            copyfile(self.ruri, dest_file_path)
        else:
            raise NotImplementedError("No handler for scheme: {}!".format(self.parsed_url_obj.scheme))

    def _copy_to_file_object(self, dest_file_object: BinaryIO) -> None:
        """Write the contents of the source to an already open, binary mode file object."""
        if self.parsed_url_obj.scheme == "s3":
            file_path = self.parsed_url_obj.path[1:]  # remove leading '/' character
            boto3_s3 = boto3.resource("s3", region_name=settings.USASPENDING_AWS_REGION)
            s3_bucket = boto3_s3.Bucket(self.parsed_url_obj.netloc)
            s3_bucket.download_fileobj(file_path, dest_file_object)
        elif self.parsed_url_obj.scheme.startswith("http"):
            with urllib.request.urlopen(self.ruri) as response:
                copyfileobj(response, dest_file_object)
        elif self.parsed_url_obj.scheme in ("file", ""):
            with open(self.ruri, "rb") as source_file_object:
                copyfileobj(source_file_object, dest_file_object)
        else:
            raise NotImplementedError("No handler for scheme: {}!".format(self.parsed_url_obj.scheme))

    def copy_to_temporary_file(self) -> str:
        """
        Sometimes it is super helpful to just have a nice, concrete, local file to work with.

        The temporary file is created atomically (O_EXCL, mode 0600) and is written through the same open
        file descriptor, so the name is never released and re-created.  This avoids a TOCTOU race in which
        another local user could plant a symlink at the name between deletion and re-creation.  The caller is
        responsible for removing the returned file.
        """
        fd, path = tempfile.mkstemp()
        try:
            with os.fdopen(fd, "wb") as tf:
                self._copy_to_file_object(tf)
        except BaseException:
            os.remove(path)
            raise
        return path

    def _handle_s3(self, text: bool) -> "SpooledTempFileIOBase":
        file_path = self.parsed_url_obj.path[1:]  # remove leading '/' character
        boto3_s3 = boto3.resource("s3", region_name=settings.USASPENDING_AWS_REGION)
        s3_bucket = boto3_s3.Bucket(self.parsed_url_obj.netloc)

        f = SpooledTempFileIOBase()  # Must be in binary mode (default)
        s3_bucket.download_fileobj(file_path, f)

        if text:
            byte_str = f._file.getvalue()
            f = SpooledTempFileIOBase(mode="r")
            f.write(byte_str.decode())

        f.seek(0)  # go to beginning of file for reading
        return f

    def _handle_http(self, text: bool) -> "SpooledTempFileIOBase":
        r = requests.get(self.ruri, allow_redirects=True)
        f = SpooledTempFileIOBase(mode="w" if text else "w+b")
        f.write(r.text if text else r.content)
        f.seek(0)  # go to beginning of file for reading
        return f

    def _handle_file(self, text: bool) -> IO:
        if self.parsed_url_obj == "file":
            file_path = self.parsed_url_obj.netloc
        else:  # if no schema provided, treat it as a relative file path
            file_path = self.parsed_url_obj.path

        return open(file_path, "r" if text else "rb")
