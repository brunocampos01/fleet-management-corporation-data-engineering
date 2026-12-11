from setuptools import find_packages, setup


test_requires = [
    "pytest",
    "pytest-cov",
    "pytest-timeout",
]

setup(
    name="fleet-management-corporation",
    version="1.0.0",
    author="DevSkiller",
    author_email="support@devskiller.com",
    packages=find_packages(exclude=["test", "test.*"]),
    python_requires=">=3.8",
    install_requires=["pyspark>=3.5,<4"],
    extras_require={
        "test": test_requires,
        "dev": test_requires + ["black"],
    },
)
