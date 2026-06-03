from setuptools import setup, find_packages

setup(
    name="sqliteworker",
    version="1.0.0",
    description="A lightweight SQLite-native background job engine",
    long_description="",
    long_description_content_type="text/markdown",
    author="SQLiteWorker Contributors",
    license="MIT",
    python_requires=">=3.9",
    packages=find_packages(include=["sqliteworker*"]),
    install_requires=[
        "click>=8.0",
    ],
    extras_require={
        "dev": [
            "pytest>=7.0",
            "pytest-cov>=4.0",
        ],
    },
    entry_points={
        "console_scripts": [
            "sqliteworker=sqliteworker.cli.main:cli",
        ],
    },
    classifiers=[
        "Development Status :: 4 - Beta",
        "Intended Audience :: Developers",
        "License :: OSI Approved :: MIT License",
        "Programming Language :: Python :: 3",
        "Programming Language :: Python :: 3.9",
        "Programming Language :: Python :: 3.10",
        "Programming Language :: Python :: 3.11",
        "Programming Language :: Python :: 3.12",
        "Topic :: Database",
        "Topic :: Software Development :: Libraries :: Python Modules",
    ],
)
