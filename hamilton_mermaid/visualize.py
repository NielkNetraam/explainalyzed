from dataclasses import dataclass
from pathlib import Path
from typing import Any

from hamilton.driver import Driver
from hamilton.graph_types import HamiltonNode


@dataclass
class ExecutionInfo:
    nodes: list[HamiltonNode]
    final_vars: list[str]
    inputs: dict[str, Any] | None
    overrides: dict[str, Any] | None
    cache: list[str] | None


def execution_nodes(
    driver: Driver,
    final_vars: list[str],
    inputs: dict[str, Any] | None = None,
    overrides: dict[str, Any] | None = None,
    cache: list[str] | None = None,
) -> ExecutionInfo:
    """Build execution metadata for the requested Hamilton final variables."""
    nodes, user_nodes = driver.graph.get_upstream_nodes(final_vars, inputs, overrides)  # ty: ignore[invalid-argument-type]
    Driver.validate_inputs(driver.graph, driver.adapter, user_nodes, inputs, nodes)  # ty: ignore[invalid-argument-type]
    all_nodes = nodes | user_nodes

    hamilton_nodes = [HamiltonNode.from_node(n) for n in all_nodes]
    hamilton_nodes = sorted(hamilton_nodes, key=lambda x: x.name)

    return ExecutionInfo(
        nodes=hamilton_nodes,
        final_vars=final_vars,
        inputs=inputs,
        overrides=overrides,
        cache=cache,
    )


def _module_name(node: HamiltonNode) -> str | None:
    """Return a node's module tag when it is a string."""
    module = node.tags.get("module")
    return module if isinstance(module, str) else None


def _select_nodes(
    execution_info: ExecutionInfo,
    only_module: str | None,
) -> tuple[list[HamiltonNode], set[str] | None]:
    """Select nodes for the requested module and retain external inputs."""
    if only_module is None:
        return execution_info.nodes, None

    matching_modules = {
        module
        for node in execution_info.nodes
        if isinstance((module := node.tags.get("module")), str)
        and (module == only_module or module.rsplit(".", 1)[-1] == only_module)
    }
    if not matching_modules:
        exception_str = f"Module not found: {only_module}"
        raise ValueError(exception_str)

    selected_nodes = [node for node in execution_info.nodes if node.tags.get("module") in matching_modules]
    selected_names = {node.name for node in selected_nodes}
    nodes_by_name = {node.name: node for node in execution_info.nodes}
    input_names = {
        dependency for node in selected_nodes for dependency in node.required_dependencies | node.optional_dependencies
    }
    nodes = [
        node
        for node in execution_info.nodes
        if node.name in selected_names
        or (node.name in input_names and nodes_by_name[node.name].tags.get("module") not in matching_modules)
    ]
    return nodes, matching_modules


def _module_members(
    nodes: list[HamiltonNode],
    selected_modules: set[str] | None,
) -> dict[str, list[str]]:
    """Collect node names grouped by module."""
    modules: dict[str, list[str]] = {}
    for node in nodes:
        module = _module_name(node)
        if module and (selected_modules is None or module in selected_modules):
            modules.setdefault(module, []).append(node.name)
    return modules


def _is_output(
    node: HamiltonNode,
    final_vars: list[str] | None,
    dependencies: set[str],
) -> bool:
    """Determine whether a node is an output in the current diagram."""
    if final_vars is not None:
        return node.name in final_vars
    return node.name not in dependencies


@dataclass
class _NodeDiagramState:
    execution_info: ExecutionInfo
    dependencies: set[str]
    compress_subgraphs: bool
    selected_modules: set[str] | None
    diagram_lines: list[str]
    function_ids: list[str]
    source_ids: list[str]
    output_ids: list[str]


def _append_node_diagram(
    node: HamiltonNode,
    node_id: str,
    state: _NodeDiagramState,
) -> None:
    """Append a node's Mermaid definition and class membership."""
    module = _module_name(node)
    node_dependencies = node.required_dependencies | node.optional_dependencies
    is_output = node_dependencies and _is_output(node, state.execution_info.final_vars, state.dependencies)
    if (
        state.compress_subgraphs
        and module
        and (state.selected_modules is None or module in state.selected_modules)
        and not is_output
    ):
        return

    label = node.name.replace('"', '\\"')
    if state.execution_info.cache and node.name in state.execution_info.cache:
        state.diagram_lines.append(f'    {node_id}[/"{label}"/]')
        state.function_ids.append(node_id)
    elif node_dependencies:
        state.diagram_lines.append(f'    {node_id}("{label}")')
        state.function_ids.append(node_id)
    else:
        state.diagram_lines.append(f'    {node_id}["{label}"]')
        state.source_ids.append(node_id)

    if is_output:
        state.output_ids.append(node_id)


def _append_module_subgraphs(
    diagram_lines: list[str],
    modules: dict[str, list[str]],
    node_ids: dict[str, str],
    *,
    compress_subgraphs: bool,
) -> dict[str, str]:
    """Append module subgraphs or compressed module nodes."""
    module_ids: dict[str, str] = {}
    for module, module_node_names in modules.items():
        subgraph_label = module.rsplit(".", 1)[-1].replace('"', '\\"')
        subgraph_id = subgraph_label.replace(".", "_")
        if compress_subgraphs:
            module_id = f"m{len(module_ids)}"
            module_ids[module] = module_id
            diagram_lines.append(f'    {module_id}("{subgraph_label}")')
            diagram_lines.append(f"    class {module_id} hamiltonSubgraph")
        else:
            diagram_lines.append(f'    subgraph {subgraph_id}["{subgraph_label}"]')
            diagram_lines.extend(
                [f"        {node_ids[node_name]}" for node_name in module_node_names],
            )
            diagram_lines.append("    end")
            diagram_lines.append(f"    class {subgraph_id} hamiltonSubgraph")
    return module_ids


def _module_for_node(node_name: str, modules: dict[str, list[str]]) -> str | None:
    """Find the module containing a node name."""
    return next(
        (module for module, module_node_names in modules.items() if node_name in module_node_names),
        None,
    )


def _build_edges(
    nodes: list[HamiltonNode],
    node_ids: dict[str, str],
    modules: dict[str, list[str]],
    module_ids: dict[str, str],
    state: _NodeDiagramState,
) -> set[tuple[str, str]]:
    """Build Mermaid edges between nodes or compressed modules."""
    edges: set[tuple[str, str]] = set()
    for node in nodes:
        node_dependencies = node.required_dependencies | node.optional_dependencies
        for dependency in node_dependencies:
            if dependency not in node_ids:
                continue
            if not state.compress_subgraphs:
                edges.add((node_ids[dependency], node_ids[node.name]))
                continue
            source_module = _module_for_node(dependency, modules)
            target_module = _module_for_node(node.name, modules)
            source_id = module_ids[source_module] if source_module is not None else node_ids[dependency]
            is_output = node_dependencies and _is_output(node, state.execution_info.final_vars, state.dependencies)
            target_id = (
                node_ids[node.name]
                if is_output and target_module is not None
                else module_ids[target_module]
                if target_module is not None
                else node_ids[node.name]
            )
            if source_id != target_id:
                edges.add((source_id, target_id))
    return edges


def write_mermaid_nodes(
    execution_info: ExecutionInfo,
    *,
    output_path: str | Path,
    compress_subgraphs: bool = False,
    only_module: str | None = None,
) -> None:
    """Write execution nodes as a Mermaid flowchart."""
    nodes, selected_modules = _select_nodes(execution_info, only_module)
    node_ids = {node.name: f"n{index}" for index, node in enumerate(nodes)}
    dependencies = {dependency for node in nodes for dependency in node.required_dependencies | node.optional_dependencies}
    lines = [
        "flowchart TD",
        "    classDef hamiltonFunction fill:#b4d8e4,stroke:#333,color:#000,font-family:Helvetica",
        "    classDef hamiltonSource fill:#fff,stroke:#333,color:#000,font-family:Helvetica,stroke-dasharray:5 5",
        "    classDef hamiltonOutput fill:#FFC857,stroke:#333,color:#000,font-family:Helvetica",
        "    classDef hamiltonSubgraph fill:#ffd,stroke:#649fb3,color:#000,font-family:Helvetica,stroke-dasharray:5 5",
        "    subgraph legend[Legend]",
        '        legendFunction("Function")',
        '        legendSource["Source"]',
        '        legendOutput("Output")',
        '        legendCache[/"Cache"/]',
        '        legendSubgraph["Module"]',
        "    end",
        "    class legendFunction hamiltonFunction",
        "    class legendSource hamiltonSource",
        "    class legendOutput hamiltonOutput",
        "    class legendCache hamiltonFunction",
        "    class legendSubgraph hamiltonSubgraph",
    ]
    function_ids = []
    source_ids = []
    output_ids = []
    modules = _module_members(nodes, selected_modules)
    diagram_lines: list[str] = []
    node_state = _NodeDiagramState(
        execution_info=execution_info,
        dependencies=dependencies,
        compress_subgraphs=compress_subgraphs,
        selected_modules=selected_modules,
        diagram_lines=diagram_lines,
        function_ids=function_ids,
        source_ids=source_ids,
        output_ids=output_ids,
    )

    for node in nodes:
        node_id = node_ids[node.name]
        _append_node_diagram(node, node_id, node_state)

    if function_ids:
        diagram_lines.append(f"    class {','.join(function_ids)} hamiltonFunction")
    if source_ids:
        diagram_lines.append(f"    class {','.join(source_ids)} hamiltonSource")
    if output_ids:
        diagram_lines.append(f"    class {','.join(output_ids)} hamiltonOutput")

    module_ids = _append_module_subgraphs(
        diagram_lines,
        modules,
        node_ids,
        compress_subgraphs=compress_subgraphs,
    )
    edges = _build_edges(
        nodes,
        node_ids,
        modules,
        module_ids,
        node_state,
    )

    for source_id, target_id in sorted(edges):
        diagram_lines.append(f"    {source_id} --> {target_id}")

    lines.append("    subgraph diagram[Diagram]")
    lines.extend(f"    {line}" for line in diagram_lines)
    lines.append("    end")
    if nodes:
        lines.append("    diagram ~~~ legend")

    Path(output_path).write_text("\n".join(lines) + "\n", encoding="utf-8")
