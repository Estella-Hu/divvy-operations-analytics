# -*- coding: utf-8 -*-

"""
Repository paths for application configuration, domain content,
and generated debug reports.
"""

from pathlib import Path
from functools import cached_property


class PathEnum:
    dir_package = Path(__file__).absolute().parent
    dir_project_root = dir_package.parent

    # Coverage report, written by agent_app.tests.helper.
    dir_htmlcov = dir_project_root / "htmlcov"

    # Split by whether the value is a secret. ``.env`` is gitignored and loaded
    # first, so it wins; ``.env.defaults`` is committed. See ``config.py``.
    path_env = dir_project_root / ".env"
    path_env_defaults = dir_project_root / ".env.defaults"

    # Application copy, domain context, and agent prompts.
    dir_data = dir_project_root / "data"

    # Read by the frontend, never parsed here. Named so that the preflight
    # check can verify they exist without importing TypeScript.
    path_site_toml = dir_data / "site.toml"
    path_business_context_md = dir_data / "business-context.md"

    # The agent's domain brain.
    path_bi_agent_system_prompt_md = dir_data / "system-prompt.md"

    dir_tmp = dir_project_root / "tmp"

    # Written by the agent's ``write_debug_report`` tool.
    path_debug_report_md = dir_tmp / "debug_report.md"

    # Python interpreter for the application environment.

    path_venv_python = dir_project_root / ".venv" / "bin" / "python"

    @cached_property
    def path_bi_agent_system_prompt_content(self) -> str:
        """Read once per process; the prompt is re-read on every agent build."""
        return self.path_bi_agent_system_prompt_md.read_text(encoding="utf-8")


path_enum = PathEnum()
