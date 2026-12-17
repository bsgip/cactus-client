from urllib.parse import urlparse

from rich.console import Console, Group, RenderableType
from rich.panel import Panel
from rich.table import Table

from cactus_client.constants import (
    CACTUS_CLIENT_VERSION,
    CACTUS_TEST_DEFINITIONS_VERSION,
)
from cactus_client.model.context import ExecutionContext
from cactus_client.model.http import ServerResponse
from cactus_client.model.output import RunOutputManager
from cactus_client.results.common import (
    ResultsEvaluation,
    context_relative_time,
)

SKIP_COLOR = "dark_orange"  # Distinct from green (success), red (failure) and yellow (not executed)


def style_str(success: bool, content: object) -> str:
    color = "green" if success else "red"
    return f"[{color}]{content}[/{color}]"


def render_console(  # noqa: C901
    console: Console,
    context: ExecutionContext,
    results: ResultsEvaluation,
    output_manager: RunOutputManager,
    strict: bool = False,
) -> None:
    """Renders a "results report" to the console output"""

    exception_steps = [sr for sr in context.progress.all_results if sr.exc]

    success = results.has_passed(strict=strict)
    success_color = "green" if success else "red"

    panel_items: list[RenderableType] = [
        "",
        f"[{success_color} b]Run #{output_manager.run_id}",
        f"[{success_color}][b]{context.test_procedure_id}[/b] {context.test_procedure.description}[/{success_color}]",
        "",
        f"[b]Output:[/b] {output_manager.run_output_dir.absolute()}",
        "",
    ]

    if results.skips_applied:
        panel_items.append(
            Panel(
                f"[b]{results.total_steps_skipped} step(s) were SKIPPED[/b] because an admin plugin could not"
                " establish the required server state. Skips were enabled for this run"
                " (--allow-skips) - this is NOT a clean compliance pass.",
                style=SKIP_COLOR,
            )
        )
        panel_items.append("")

    metadata_table = Table(show_header=False, expand=True)
    metadata_table.add_column(style="b")
    metadata_table.add_column()
    metadata_table.add_row("Completed", style_str(results.execution_complete, results.execution_complete))
    metadata_table.add_row(
        "Steps",
        style_str(
            results.all_steps_passed,
            f"{results.total_steps_passed}/{results.total_steps} passed",
        ),
    )
    if results.skips_applied:
        metadata_table.add_row(
            "Skipped",
            f"[b {SKIP_COLOR}]{results.total_steps_skipped}[/b {SKIP_COLOR}]",
        )
    metadata_table.add_row("Warnings", style_str(results.no_warnings, f"[b]{results.total_warnings}[/b]"))
    metadata_table.add_row(
        "XSD Errors",
        style_str(results.no_xsd_errors, f"[b]{results.total_xsd_errors}[/b]"),
    )
    metadata_table.add_row("Started", context.created_at.strftime("%Y-%m-%d %H:%M:%S"))
    metadata_table.add_row("Duration", str(results.created_at - context.created_at))
    panel_items.append(metadata_table)

    server_table = Table(title="Server", title_justify="left", show_header=False, expand=True)
    server_table.add_column(style="b")
    server_table.add_column()
    server_table.add_row("dcap", context.server_config.device_capability_uri)
    server_table.add_row("verify ssl", str(context.server_config.verify_ssl))
    server_table.add_row("verify host name", str(context.server_config.verify_host_name))
    server_table.add_row("serca pem file", str(context.server_config.serca_pem_file))
    server_table.add_row("notification uri", str(context.server_config.notification_uri))
    server_table.add_row("notification admin uri", str(context.server_config.notification_admin_uri))
    server_table.add_row("pen", str(context.server_config.pen))
    refetch_delay_ms = (
        context.run_config.refetch_delay_ms
        if context.run_config.refetch_delay_ms is not None
        else context.server_config.refetch_delay_ms
    )
    server_table.add_row("refetch delay ms", str(refetch_delay_ms))
    panel_items.append(server_table)

    client_table = Table(title="Client(s)", title_justify="left", show_header=False, expand=True)
    client_table.add_column(style="b")
    client_table.add_column()
    for client_alias, client in sorted(context.clients_by_alias.items()):
        client_table.add_row("alias", client_alias)
        client_table.add_row("type", str(client.client_config.type))
        client_table.add_row("lfdi", client.client_config.lfdi)
        client_table.add_row("sfdi", str(client.client_config.sfdi))
        client_table.add_row("pen", str(client.client_config.pen))
        client_table.add_row("max watts", str(client.client_config.max_watts))
        client_table.add_section()
    panel_items.append(client_table)

    if context.warnings.warnings:
        warnings_table = Table(title="Warnings", title_justify="left", show_header=False, expand=True)
        for warning in context.warnings.warnings:
            warnings_table.add_row(
                context_relative_time(context, warning.created_at),
                warning.source_id(),
                warning.message,
                style="red",
            )
        panel_items.append(warnings_table)

    # Steps table - show the results of any step executions grouped by their parent step
    steps_table = Table(title="Steps", title_justify="left", show_header=False, expand=True)

    for step in context.test_procedure.steps:
        progress = context.progress.progress_by_step_id.get(step.id, None)

        # "Header" row
        if progress is not None and progress.result is not None and progress.result.is_skipped():
            steps_table.add_row(step.id, f"Skipped: {progress.result.skip_reason}", style=f"b {SKIP_COLOR}")
        elif progress is None or not progress.step_execution_completions:
            steps_table.add_row(step.id, "Not Executed", style="b yellow")
        elif progress.result and progress.result.is_passed():
            steps_table.add_row(step.id, "Success", style="b green")
        else:
            steps_table.add_row(step.id, "Failed", style="b red")

        # Then show each attempt
        completions = [] if progress is None else progress.step_execution_completions
        for step_completion in completions:
            if step_completion.exc:
                progress_result = f"Exception: {step_completion.exc}"
            elif step_completion.check_result and not step_completion.check_result.passed:
                progress_result = f"Check Failure: {step_completion.check_result.description}"
            else:
                progress_result = "Passed"
            steps_table.add_row(
                context_relative_time(context, step_completion.created_at),
                progress_result,
                style="green" if step_completion.is_success() else "red",
            )

        steps_table.add_section()
    panel_items.append(steps_table)

    if context.responses.responses:
        requests_table = Table(title="Requests", title_justify="left", show_header=False, expand=True)
        is_multi_client = len(context.clients_by_alias) > 1

        for idx, response in enumerate(context.responses.responses):
            if response.body:
                xsd = "\n".join(response.xsd_errors) if response.xsd_errors else "valid"
            else:
                xsd = ""

            if isinstance(response, ServerResponse):
                request_time = response.request.created_at
                parsed = urlparse(response.url)
                url = parsed.path + (f"?{parsed.query}" if parsed.query else "")
                status = str(response.status)
            else:
                request_time = response.received_at
                url = f"Notification from '{response.remote}'"
                status = ""

            row: list[str] = [f"{idx:03}", context_relative_time(context, request_time)]
            if is_multi_client:
                row.append(response.client_alias)
            row.extend([response.method, url, status, xsd])

            requests_table.add_row(*row, style="red" if response.xsd_errors else "green")

        panel_items.append(requests_table)

    if exception_steps:
        exc_table = Table(
            title="Exceptions",
            title_justify="left",
            show_header=False,
            expand=True,
            style="red",
        )
        for step_result in exception_steps:
            exc_table.add_row(step_result.step.id, str(step_result.exc))
        panel_items.append(exc_table)

    cert_panel = Panel(
        Group(*panel_items),
        title=f"{'[green]success[/green]' if success else '[red]failed[/red]'}",
        border_style="green" if success else "red",
        expand=False,
        subtitle=f"🌵 cactus {CACTUS_CLIENT_VERSION} test definitions {CACTUS_TEST_DEFINITIONS_VERSION} 🌵",
    )

    console.print(cert_panel)
