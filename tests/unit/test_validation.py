"""
Unit tests for :mod:`pyiron_workflow.validation`.

These tests construct small :class:`Workflow` instances directly and invoke
`validate_edge` against them in isolation (i.e. not through
:meth:`Workflow.add_edge`, which now wraps the validator).
"""

from __future__ import annotations

import inspect
import unittest
from collections.abc import Iterable, Sequence

import flowrep as fr
import rdflib
from unit import _fixtures

from pyiron_workflow import (
    atomic_node,
    constant,
    constructors,
    dag,
    datatypes,
    execution,
    validation,
    workflow_node,
)


@fr.atomic
def _takes_optional_dict_and_collections(
    radii: dict[str, float] | None,
    items: Sequence[int],
    stream: Iterable[int],
) -> int:
    return len(items) + len(list(stream)) + (len(radii) if radii else 0)


@fr.atomic
def _sum_radii(radii: dict[str, float]) -> float:
    return sum(radii.values())


class TestValidateEdge(unittest.TestCase):
    """Direct tests of `validate_edge` — does not flow through `add_edge`."""

    # ---------- helpers ----------------------------------------------------

    def _sibling_workflow(self, src_factory, tgt_factory):
        wf = _fixtures.build_workflow(
            node_specs={"src": src_factory, "tgt": tgt_factory},
            label="wf",
        )
        edge = datatypes.EdgeTuple(
            fr.schemas.SourceHandle(node="src", port="output_0"),
            fr.schemas.TargetHandle(node="tgt", port="x"),
        )
        return wf, edge

    def _parent_workflow_with_input_hint(self, child_factory, hint):
        wf = _fixtures.build_workflow(
            inputs=["p"],
            node_specs={"child": child_factory},
            label="wf",
        )
        wf.add_port_hint(wf.inputs["p"], hint)
        edge = datatypes.EdgeTuple(
            fr.schemas.InputSource(port="p"),
            fr.schemas.TargetHandle(node="child", port="x"),
        )
        return wf, edge

    def _parent_workflow_with_output_hint(self, child_factory, hint):
        wf = _fixtures.build_workflow(
            outputs=["p"],
            node_specs={"child": child_factory},
            label="wf",
        )
        wf.add_port_hint(wf.outputs["p"], hint)
        edge = datatypes.EdgeTuple(
            fr.schemas.SourceHandle(node="child", port="output_0"),
            fr.schemas.OutputTarget(port="p"),
        )
        return wf, edge

    # ---------- hint combinations on sibling edges -------------------------

    def test_sibling_no_hint_no_hint(self):
        wf, edge = self._sibling_workflow(
            _fixtures.atomic_add_node, _fixtures.atomic_add_node
        )
        self.assertIs(validation.validate_edge(edge, wf), edge)

    def test_sibling_source_hint_only(self):
        wf, edge = self._sibling_workflow(
            _fixtures.typed_int_node, _fixtures.atomic_add_node
        )
        self.assertIs(validation.validate_edge(edge, wf), edge)

    def test_sibling_target_hint_only(self):
        wf, edge = self._sibling_workflow(
            _fixtures.atomic_add_node, _fixtures.typed_int_node
        )
        self.assertIs(validation.validate_edge(edge, wf), edge)

    def test_sibling_both_hinted_ok(self):
        wf, edge = self._sibling_workflow(
            _fixtures.typed_int_node, _fixtures.typed_int_node
        )
        self.assertIs(validation.validate_edge(edge, wf), edge)

    def test_sibling_both_hinted_fail(self):
        wf, edge = self._sibling_workflow(
            _fixtures.typed_float_node, _fixtures.typed_int_node
        )
        with self.assertRaises(TypeError) as ctx:
            validation.validate_edge(edge, wf)
        msg = str(ctx.exception)
        self.assertIn("wf", msg)
        self.assertIn("float", msg)
        self.assertIn("int", msg)

    # ---------- input edges (parent → child) -------------------------------

    def test_input_edge_both_hinted_ok(self):
        wf, edge = self._parent_workflow_with_input_hint(_fixtures.typed_int_node, int)
        self.assertIs(validation.validate_edge(edge, wf), edge)

    def test_input_edge_both_hinted_fail(self):
        wf, edge = self._parent_workflow_with_input_hint(
            _fixtures.typed_int_node, float
        )
        with self.assertRaises(TypeError) as ctx:
            validation.validate_edge(edge, wf)
        self.assertIn("float", str(ctx.exception))
        self.assertIn("int", str(ctx.exception))

    # ---------- output edges (child → parent) ------------------------------

    def test_output_edge_both_hinted_ok(self):
        wf, edge = self._parent_workflow_with_output_hint(_fixtures.typed_int_node, int)
        self.assertIs(validation.validate_edge(edge, wf), edge)

    def test_output_edge_both_hinted_fail(self):
        wf, edge = self._parent_workflow_with_output_hint(
            _fixtures.typed_int_node, float
        )
        with self.assertRaises(TypeError) as ctx:
            validation.validate_edge(edge, wf)
        self.assertIn("int", str(ctx.exception))
        self.assertIn("float", str(ctx.exception))

    # ---------- strict mode -------------------------------------------------

    def test_strict_rejects_unfulfilled_request(self):
        # target hinted (int), source unhinted (add)
        wf, edge = self._sibling_workflow(
            _fixtures.atomic_add_node, _fixtures.typed_int_node
        )
        with self.assertRaises(TypeError) as ctx:
            validation.validate_edge(edge, wf, strict=True)
        self.assertIn("strict", str(ctx.exception))

    def test_default_allows_unfulfilled_request(self):
        wf, edge = self._sibling_workflow(
            _fixtures.atomic_add_node, _fixtures.typed_int_node
        )
        self.assertIs(validation.validate_edge(edge, wf), edge)

    def test_strict_allows_both_unhinted(self):
        wf, edge = self._sibling_workflow(
            _fixtures.atomic_add_node, _fixtures.atomic_add_node
        )
        self.assertIs(validation.validate_edge(edge, wf, strict=True), edge)

    def test_strict_allows_source_only_hinted(self):
        # source hinted (int), target unhinted (add) -> target imposes nothing
        wf, edge = self._sibling_workflow(
            _fixtures.typed_int_node, _fixtures.atomic_add_node
        )
        self.assertIs(validation.validate_edge(edge, wf, strict=True), edge)

    def test_strict_still_rejects_mismatch(self):
        wf, edge = self._sibling_workflow(
            _fixtures.typed_float_node, _fixtures.typed_int_node
        )
        with self.assertRaises(TypeError):
            validation.validate_edge(edge, wf, strict=True)


class TestTypeValidationReport(unittest.TestCase):
    """Direct construction of reports — exercises `valid`/`complete` logic."""

    def _edge(self, src="a", tgt="b") -> datatypes.EdgeTuple:
        return datatypes.EdgeTuple(
            fr.schemas.SourceHandle(node=src, port="output_0"),
            fr.schemas.TargetHandle(node=tgt, port="x"),
        )

    def test_clean_report_is_valid_and_complete(self):
        r = validation.TypeValidationReport("g", [], [], {})
        self.assertTrue(r.valid)
        self.assertTrue(r.complete)

    def test_invalid_edge_makes_invalid_not_incomplete(self):
        r = validation.TypeValidationReport("g", [self._edge()], [], {})
        self.assertFalse(r.valid)
        self.assertTrue(r.complete)

    def test_unfulfilled_edge_makes_incomplete_not_invalid(self):
        r = validation.TypeValidationReport("g", [], [self._edge()], {})
        self.assertTrue(r.valid)
        self.assertFalse(r.complete)

    def test_notparseable_child_is_complete_false_valid_true(self):
        r = validation.TypeValidationReport(
            "g", [], [], {"c": validation.NotParseable()}
        )
        self.assertTrue(r.valid)
        self.assertFalse(r.complete)

    def test_validity_recurses_into_subreports(self):
        bad_child = validation.TypeValidationReport("g.c", [self._edge()], [], {})
        r = validation.TypeValidationReport("g", [], [], {"c": bad_child})
        self.assertFalse(r.valid)

    def test_completeness_recurses_into_subreports(self):
        incomplete_child = validation.TypeValidationReport(
            "g.c", [], [self._edge()], {}
        )
        r = validation.TypeValidationReport("g", [], [], {"c": incomplete_child})
        self.assertTrue(r.valid)
        self.assertFalse(r.complete)

    def test_notparseable_class_attributes(self):
        np = validation.NotParseable()
        self.assertTrue(np.valid)
        self.assertFalse(np.complete)


class TestValidateTypes(unittest.TestCase):
    """End-to-end `validate_types` over small graphs."""

    def _sibling_wf(self, src_factory, tgt_factory, *, type_validate=True):
        wf = _fixtures.build_workflow(
            node_specs={"src": src_factory, "tgt": tgt_factory}, label="wf"
        )
        edge = datatypes.EdgeTuple(
            fr.schemas.SourceHandle(node="src", port="output_0"),
            fr.schemas.TargetHandle(node="tgt", port="x"),
        )
        wf.add_edge(edge, type_validate=type_validate)
        return wf

    def test_clean_hinted_dag_valid_and_complete(self):
        wf = self._sibling_wf(_fixtures.typed_int_node, _fixtures.typed_int_node)
        report = validation.validate_types(wf)
        self.assertTrue(report.valid)
        self.assertTrue(report.complete)

    def test_mismatch_is_invalid(self):
        wf = self._sibling_wf(
            _fixtures.typed_float_node, _fixtures.typed_int_node, type_validate=False
        )
        report = validation.validate_types(wf)
        self.assertFalse(report.valid)
        self.assertEqual(len(report.invalid_edges), 1)

    def test_both_unhinted_is_valid_and_complete(self):
        wf = self._sibling_wf(_fixtures.atomic_add_node, _fixtures.atomic_add_node)
        report = validation.validate_types(wf)
        self.assertTrue(report.valid)
        self.assertTrue(report.complete)

    def test_unfulfilled_request_is_incomplete_not_invalid(self):
        wf = self._sibling_wf(_fixtures.atomic_add_node, _fixtures.typed_int_node)
        report = validation.validate_types(wf)
        self.assertTrue(report.valid)
        self.assertFalse(report.complete)
        self.assertEqual(len(report.unfulfilled_edges), 1)

    def test_source_only_hinted_is_valid_and_complete(self):
        wf = self._sibling_wf(_fixtures.typed_int_node, _fixtures.atomic_add_node)
        report = validation.validate_types(wf)
        self.assertTrue(report.valid)
        self.assertTrue(report.complete)

    def test_atomic_is_trivially_valid_and_complete(self):
        report = validation.validate_types(_fixtures.atomic_add_node())
        self.assertTrue(report.valid)
        self.assertTrue(report.complete)
        self.assertEqual(report.subreports, {})

    def test_bad_target_type_raises(self):
        with self.assertRaises(TypeError):
            validation.validate_types(object())  # type: ignore[arg-type]

    def test_recipe_input_builds_macro(self):
        report = validation.validate_types(_fixtures.macro.flowrep_recipe)
        self.assertIsInstance(report, validation.TypeValidationReport)
        self.assertEqual(report.name, "from_recipe")

    def test_flow_control_child_is_notparseable(self):
        wf = workflow_node.Workflow("wf")
        wf.add_node(_fixtures.foreach_node("fe"))
        report = validation.validate_types(wf)
        self.assertIsInstance(report.subreports["fe"], validation.NotParseable)
        self.assertTrue(report.valid)  # no actual type error
        self.assertFalse(report.complete)  # but something was unparseable

    def test_nested_failure_drives_top_level_invalid(self):
        inner = self._sibling_wf(
            _fixtures.typed_float_node, _fixtures.typed_int_node, type_validate=False
        )
        outer = workflow_node.Workflow("outer")
        outer.add_node(inner)
        report = validation.validate_types(outer)
        self.assertFalse(report.valid)
        self.assertIsInstance(report.subreports["wf"], validation.TypeValidationReport)

    def test_text_clean_report_is_ok(self):
        report = validation.validate_types(
            self._sibling_wf(_fixtures.typed_int_node, _fixtures.typed_int_node)
        )
        self.assertIn("valid=True", report.text)
        self.assertIn("complete=True", report.text)
        self.assertTrue(report.text.rstrip().endswith("OK"))

    def test_text_lists_both_edge_buckets(self):
        invalid = self._sibling_wf(
            _fixtures.typed_float_node, _fixtures.typed_int_node, type_validate=False
        )
        report = validation.validate_types(invalid)
        self.assertIn("invalid edges:", report.text)

        unfulfilled = self._sibling_wf(
            _fixtures.atomic_add_node, _fixtures.typed_int_node
        )
        self.assertIn("unfulfilled edges:", validation.validate_types(unfulfilled).text)

    def test_text_nested_has_no_double_indent(self):
        outer = workflow_node.Workflow("outer")
        outer.add_node(
            self._sibling_wf(
                _fixtures.typed_float_node,
                _fixtures.typed_int_node,
                type_validate=False,
            )
        )
        report = validation.validate_types(outer)
        # The child header is indented exactly one tab deeper than the parent's.
        self.assertIn("\n\tType validation for 'outer.wf'", report.text)

    def test_text_renders_notparseable_child(self):
        wf = workflow_node.Workflow("wf")
        wf.add_node(_fixtures.foreach_node("fe"))
        report = validation.validate_types(wf)
        # `repr` round-trips through `text`; the NotParseable child is listed.
        self.assertEqual(repr(report), report.text)
        self.assertIn("fe: <NOT PARSEABLE>", report.text)


class TestCombinedValidationReport(unittest.TestCase):
    """`.valid` composition — does NOT exercise the ontology machinery."""

    def _types_report(self, *, valid: bool) -> validation.TypeValidationReport:
        edges = (
            []
            if valid
            else [
                datatypes.EdgeTuple(
                    fr.schemas.SourceHandle(node="a", port="output_0"),
                    fr.schemas.TargetHandle(node="b", port="x"),
                )
            ]
        )
        return validation.TypeValidationReport("g", edges, [], {})

    def _meta_report(self, *, valid: bool) -> validation.SemantikonValidationReport:
        # Hand-built report: no semantikon call, just the dataclass container.
        return validation.SemantikonValidationReport(
            valid=valid, graph=rdflib.Graph(), text="ok" if valid else "bad"
        )

    def test_valid_when_both_present_and_valid(self):
        report = validation.CombinedValidationReport(
            self._types_report(valid=True), self._meta_report(valid=True)
        )
        self.assertTrue(report.valid)

    def test_invalid_when_types_invalid(self):
        report = validation.CombinedValidationReport(
            self._types_report(valid=False), self._meta_report(valid=True)
        )
        self.assertFalse(report.valid)

    def test_invalid_when_metadata_invalid(self):
        report = validation.CombinedValidationReport(
            self._types_report(valid=True), self._meta_report(valid=False)
        )
        self.assertFalse(report.valid)

    def test_none_components_are_ignored(self):
        report = validation.CombinedValidationReport(
            self._types_report(valid=True), None
        )
        self.assertTrue(report.valid)

    def test_both_none_is_vacuously_valid(self):
        report = validation.CombinedValidationReport(None, None)
        self.assertTrue(report.valid)

    def test_repr_is_a_string(self):
        report = validation.CombinedValidationReport(
            self._types_report(valid=True), self._meta_report(valid=True)
        )
        self.assertIsInstance(repr(report), str)


class TestValidatePlan(unittest.TestCase):
    """`validate_plan` with ontology disabled (the only branch we test now)."""

    def _typed_wf(self) -> workflow_node.Workflow:
        return _fixtures.build_workflow(
            node_specs={
                "src": _fixtures.typed_int_node,
                "tgt": _fixtures.typed_int_node,
            },
            label="wf",
        )

    def test_macro_types_only(self):
        report = validation.validate_plan(_fixtures.macro_node(), do_ontology=False)
        self.assertIsInstance(report, validation.CombinedValidationReport)
        self.assertIsInstance(report.types, validation.TypeValidationReport)
        self.assertIsNone(report.metadata)
        self.assertTrue(report.valid)

    def test_workflow_types_only(self):
        report = validation.validate_plan(self._typed_wf(), do_ontology=False)
        self.assertIsInstance(report.types, validation.TypeValidationReport)
        self.assertIsNone(report.metadata)
        self.assertTrue(report.valid)

    def test_both_disabled_is_vacuously_valid(self):
        report = validation.validate_plan(
            _fixtures.macro_node(), do_types=False, do_ontology=False
        )
        self.assertIsNone(report.types)
        self.assertIsNone(report.metadata)
        self.assertTrue(report.valid)


class TestNodeValidateMethods(unittest.TestCase):
    """`.validate` forwards `self` + kwargs to `validate_plan` (ontology off)."""

    def test_macro_validate_forwards(self):
        report = _fixtures.macro_node().validate(do_ontology=False)
        self.assertIsInstance(report, validation.CombinedValidationReport)
        self.assertIsInstance(report.types, validation.TypeValidationReport)
        self.assertIsNone(report.metadata)

    def test_workflow_validate_forwards(self):
        wf = _fixtures.build_workflow(
            node_specs={
                "src": _fixtures.typed_int_node,
                "tgt": _fixtures.typed_int_node,
            },
            label="wf",
        )
        report = wf.validate(do_ontology=False)
        self.assertIsInstance(report, validation.CombinedValidationReport)
        self.assertIsNone(report.metadata)


class TestValidationSignatureCoherence(unittest.TestCase):
    """Ensure that the validation methods are consistent with their signatures."""

    def test_validate_signatures_match_validate_plan(self):
        base = list(inspect.signature(validation.validate_plan).parameters)[
            1:
        ]  # drop `target`
        for fn in (
            dag.Macro.validate,
            workflow_node.Workflow.validate,
        ):
            self.assertEqual(
                list(inspect.signature(fn).parameters)[1:], base
            )  # drop `self`


class TestValidateOntology(unittest.TestCase):
    """`validate_ontology` over the clothes pipeline (real semantikon/SHACL)."""

    def test_correct_macro_node_is_valid(self):
        report = validation.validate_ontology(_fixtures.clothes_correct_macro_node())
        self.assertTrue(report.valid)

    def test_incorrect_macro_node_is_invalid(self):
        report = validation.validate_ontology(_fixtures.clothes_incorrect_macro_node())
        self.assertFalse(report.valid)

    def test_report_is_semantikon_report(self):
        report = validation.validate_ontology(_fixtures.clothes_correct_macro_node())
        self.assertIsInstance(report, validation.SemantikonValidationReport)
        self.assertIsInstance(report.valid, bool)
        self.assertIsInstance(report.graph, rdflib.Graph)
        self.assertIsInstance(report.text, str)

    def test_text_conforms_line(self):
        correct = validation.validate_ontology(_fixtures.clothes_correct_macro_node())
        incorrect = validation.validate_ontology(
            _fixtures.clothes_incorrect_macro_node()
        )
        self.assertIn("Conforms: True", correct.text)
        self.assertIn("Conforms: False", incorrect.text)

    def test_incorrect_text_mentions_violation(self):
        report = validation.validate_ontology(_fixtures.clothes_incorrect_macro_node())
        self.assertIn("Violation", report.text)

    def test_repr_returns_text(self):
        report = validation.validate_ontology(_fixtures.clothes_correct_macro_node())
        self.assertEqual(str(report), report.text)

    def test_run_input_branch(self):
        # The `execution.Run` branch: run with a hashable value, then validate
        # the resulting Run. The bodies return their input unchanged.
        node = _fixtures.clothes_correct_macro_node()
        run = node.run(clothes="shirt")
        self.assertIsInstance(run, execution.Run)
        report = validation.validate_ontology(run)
        self.assertTrue(report.valid)

    def test_extra_knowledge_empty_graph_is_noop(self):
        report = validation.validate_ontology(
            _fixtures.clothes_correct_macro_node(),
            extra_knowledge=rdflib.Graph(),
        )
        self.assertTrue(report.valid)

    def test_bad_input_type_raises(self):
        with self.assertRaises(TypeError):
            validation.validate_ontology(object())  # type: ignore[arg-type]


class TestValidatePlanOntology(unittest.TestCase):
    """`validate_plan` / `Node.validate` with the ontology branch enabled."""

    def test_correct_macro_plan_valid(self):
        report = validation.validate_plan(_fixtures.clothes_correct_macro_node())
        self.assertIsInstance(report, validation.CombinedValidationReport)
        self.assertIsInstance(report.types, validation.TypeValidationReport)
        self.assertIsInstance(report.metadata, validation.SemantikonValidationReport)
        self.assertTrue(report.valid)

    def test_incorrect_macro_plan_invalid(self):
        report = validation.validate_plan(_fixtures.clothes_incorrect_macro_node())
        # Types are fine for this graph; ontology drives the failure.
        self.assertTrue(report.types.valid)
        self.assertFalse(report.metadata.valid)
        self.assertFalse(report.valid)

    def test_ontology_only(self):
        report = validation.validate_plan(
            _fixtures.clothes_correct_macro_node(), do_types=False
        )
        self.assertIsNone(report.types)
        self.assertIsInstance(report.metadata, validation.SemantikonValidationReport)
        self.assertTrue(report.metadata.valid)

    def test_node_validate_runs_ontology(self):
        report = workflow_node.Workflow(
            _fixtures.my_correct_macro.flowrep_recipe
        ).validate()
        self.assertIsInstance(report, validation.CombinedValidationReport)
        self.assertIsInstance(report.metadata, validation.SemantikonValidationReport)
        self.assertTrue(report.valid)

    def test_combined_repr_is_string(self):
        report = validation.validate_plan(_fixtures.clothes_correct_macro_node())
        self.assertIsInstance(repr(report), str)
        self.assertTrue(repr(report))


class TestConstantEdgeValidation(unittest.TestCase):
    def test_valid_container_constant_passes(self) -> None:
        wf = workflow_node.Workflow("wf")
        wf.add_node(_fixtures.typed_list_node("consumer"))
        wf.add_node(constant.Constant.from_value([1, 2], "c"))
        edge = datatypes.EdgeTuple(
            fr.schemas.SourceHandle(node="c", port="constant"),
            fr.schemas.TargetHandle(node="consumer", port="x"),
        )
        self.assertIs(edge, validation.validate_edge(edge, wf))

    def test_mismatched_container_constant_raises(self) -> None:
        wf = workflow_node.Workflow("wf")
        wf.add_node(_fixtures.typed_list_node("consumer"))
        wf.add_node(constant.Constant.from_value([4.2, 3.1], "c"))
        edge = datatypes.EdgeTuple(
            fr.schemas.SourceHandle(node="c", port="constant"),
            fr.schemas.TargetHandle(node="consumer", port="x"),
        )
        with self.assertRaises(TypeError):
            validation.validate_edge(edge, wf)

    def test_container_constant_matches_union_and_abc_targets(self) -> None:
        wf = workflow_node.Workflow("wf")
        wf.n = atomic_node.Atomic(
            _takes_optional_dict_and_collections.flowrep_recipe, "n"
        )
        wf.n(radii={"Cu": 0.8}, items=[1, 2, 3], stream=[4, 5])
        report = validation.validate_types(wf)
        self.assertTrue(report.valid)
        self.assertTrue(report.complete)

        with self.assertRaises(TypeError):
            wf.n(radii={"Cu": "not-a-float"})
        with self.assertRaises(TypeError):
            wf.n(items=[1.5, 2.5])
        with self.assertRaises(TypeError):
            wf.n(stream=42)

    def test_container_constant_survives_macro_roundtrip(self) -> None:
        wf = workflow_node.Workflow("wf")
        wf.n = atomic_node.Atomic(_sum_radii.flowrep_recipe, "n")
        wf.n(radii={"Cu": 0.8})

        rebuilt = constructors.macro2workflow(constructors.workflow2macro(wf))
        report = validation.validate_types(rebuilt)
        self.assertTrue(report.valid)
        self.assertTrue(report.complete)

    def test_mismatched_scalar_constant_still_raises(self) -> None:
        wf = workflow_node.Workflow("wf")
        wf.add_node(_fixtures.typed_int_node("consumer"))
        wf.add_node(constant.Constant.from_value("nope", "c"))
        edge = datatypes.EdgeTuple(
            fr.schemas.SourceHandle(node="c", port="constant"),
            fr.schemas.TargetHandle(node="consumer", port="x"),
        )
        with self.assertRaises(TypeError):
            validation.validate_edge(edge, wf)

    def test_matching_scalar_constant_passes(self) -> None:
        wf = workflow_node.Workflow("wf")
        wf.add_node(_fixtures.typed_int_node("consumer"))
        wf.add_node(constant.Constant.from_value(7, "c"))
        edge = datatypes.EdgeTuple(
            fr.schemas.SourceHandle(node="c", port="constant"),
            fr.schemas.TargetHandle(node="consumer", port="x"),
        )
        self.assertIs(edge, validation.validate_edge(edge, wf))

    def test_validate_types_reports_valid_container_constant_as_complete(self) -> None:
        wf = workflow_node.Workflow("wf")
        wf.add_node(_fixtures.typed_list_node("consumer"))
        wf.add_node(constant.Constant.from_value([1, 2], "c"))
        wf.add_edge(
            datatypes.EdgeTuple(
                fr.schemas.SourceHandle(node="c", port="constant"),
                fr.schemas.TargetHandle(node="consumer", port="x"),
            ),
        )
        report = validation.validate_types(wf)
        self.assertEqual([], report.invalid_edges)
        self.assertEqual([], report.unfulfilled_edges)
        self.assertTrue(report.valid)
        self.assertTrue(report.complete)

    def test_validate_types_flags_invalid_container_constant(self) -> None:
        wf = workflow_node.Workflow("wf")
        wf.add_node(_fixtures.typed_list_node("consumer"))
        wf.add_node(constant.Constant.from_value([4.2, 3.1], "c"))
        edge = datatypes.EdgeTuple(
            fr.schemas.SourceHandle(node="c", port="constant"),
            fr.schemas.TargetHandle(node="consumer", port="x"),
        )
        wf.add_edge(edge, type_validate=False)
        report = validation.validate_types(wf)
        self.assertEqual([edge], report.invalid_edges)
        self.assertEqual([], report.unfulfilled_edges)
        self.assertFalse(report.valid)
        self.assertTrue(report.complete)


if __name__ == "__main__":
    unittest.main()
