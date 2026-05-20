"""MiMo Swarm — Multi-Agent Orchestration Framework."""

from setuptools import setup, find_packages

setup(
    name="mimo-swarm",
    version="1.0.0",
    description="Multi-Agent Orchestration Framework — Spawn, Coordinate, Self-Heal & Scale Thousands of Autonomous Agents",
    long_description=open("README.md").read(),
    long_description_content_type="text/markdown",
    author="MiMo Swarm Team",
    license="MIT",
    packages=find_packages(),
    python_requires=">=3.11",
    install_requires=[
        "fastapi>=0.104.0",
        "uvicorn>=0.24.0",
        "pydantic>=2.0.0",
        "click>=8.0.0",
        "pyyaml>=6.0.0",
    ],
    extras_require={
        "dev": [
            "pytest>=7.4.0",
            "pytest-asyncio>=0.23.0",
            "black>=23.0.0",
            "ruff>=0.1.0",
            "mypy>=1.7.0",
        ],
    },
    entry_points={
        "console_scripts": [
            "mimo-swarm=src.cli:main",
        ],
    },
    classifiers=[
        "Development Status :: 4 - Beta",
        "Intended Audience :: Developers",
        "License :: OSI Approved :: MIT License",
        "Programming Language :: Python :: 3.11",
        "Programming Language :: Python :: 3.12",
        "Topic :: Scientific/Engineering :: Artificial Intelligence",
    ],
)
