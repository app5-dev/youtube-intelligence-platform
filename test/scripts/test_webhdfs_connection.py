
import os
from uuid import uuid4

import requests


BASE_URL = os.environ.get(
    "HDFS_WEBHDFS_URL",
    "http://namenode:9870",
)

path = f"/youtube/bronze/_webhdfs_probe_{uuid4().hex}.txt"
url = f"{BASE_URL}/webhdfs/v1{path}"
content = b"WebHDFS connection test"

# Development cluster using Hadoop simple authentication.
params = {"user.name": "hadoop"}

try:
    # Step 1: Request the DataNode upload location.
    response = requests.put(
        url,
        params={**params, "op": "CREATE", "overwrite": "false"},
        allow_redirects=False,
        timeout=15,
    )
    response.raise_for_status()
    assert response.status_code == 307, response.text

    # Step 2: Send file content to the DataNode.
    response = requests.put(
        response.headers["Location"],
        data=content,
        timeout=15,
    )
    response.raise_for_status()
    assert response.status_code == 201

    print("HDFS upload: PASSED")

    # Step 3: Request the read location.
    response = requests.get(
        url,
        params={**params, "op": "OPEN"},
        allow_redirects=False,
        timeout=15,
    )
    response.raise_for_status()
    assert response.status_code == 307

    # Step 4: Read file content from DataNode.
    response = requests.get(
        response.headers["Location"],
        timeout=15,
    )
    response.raise_for_status()

    assert response.content == content

    print("HDFS read verification: PASSED")

finally:
    # Delete only this uniquely named test file.
    response = requests.delete(
        url,
        params={**params, "op": "DELETE"},
        timeout=15,
    )
    response.raise_for_status()
    assert response.json()["boolean"] is True

    print("HDFS test cleanup: PASSED")
