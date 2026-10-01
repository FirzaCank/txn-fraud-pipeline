"""Package the local modules so Dataflow workers can import them."""

import setuptools

setuptools.setup(name="txn-pipeline", version="0.1.0", packages=["common", "s2_transform"])
