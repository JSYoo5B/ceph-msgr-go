from pathlib import Path
import subprocess
import tempfile
import unittest

import ci_change_plan as plan


class ChangePlanTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.root = Path(self.tmp.name)
        self.git('init', '-q')
        self.write('README.md', 'before\n')
        self.write('.github/workflows/platform-checks.yml', "jobs:\n  unit:\n    if: contains(fromJSON(inputs.matrix).fixed, 'unit')\n")
        # The groups are the identifier prefixes of the rows declared beside the tests.
        self.write('integration/rows_test.go', ''.join(
            '//scenario:row %s.aes key=aes\n//fixture:shareable x\nfunc TestCeph%dIntegration(t *testing.T) {}\n' % (group, index)
            for index, group in enumerate(('mon-mgr', 'osd', 'mds-sessions', 'rbd'))))
        self.base = self.commit()

    def git(self, *args):
        return subprocess.check_output(['git', '-c', 'user.name=CI test', '-c',
                                        'user.email=ci@example.invalid', '-c', 'commit.gpgsign=false', *args],
                                       cwd=self.root, stderr=subprocess.PIPE).decode().strip()

    def write(self, name, text):
        path = self.root / name
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(text)

    def commit(self):
        self.git('add', '.')
        self.git('commit', '-qm', 'Synthetic planner fixture')
        return self.git('rev-parse', 'HEAD')

    def result(self, **kwargs):
        args = dict(event='pull_request', target='develop', fork=False, base=self.base, head=self.git('rev-parse','HEAD'))
        args.update(kwargs)
        return plan.plan(self.root, **args)

    def test_readme_validation_runs_on_develop_and_main(self):
        self.write('README.md', 'scenario_plan.py env missing-row\n')
        self.commit()
        result = self.result()
        self.assertFalse(result['docs_only'])
        self.assertFalse(self.result(target="main")["docs_only"])
        self.assertEqual(result["documentation_inputs"], ["README.md"])
        docs = [(p.name, p.read_text()) for p in plan.scenario_plan.documentation_files(self.root)]
        self.assertIn("unknown scenario missing-row", str(plan.scenario_plan.reproduction_problems(docs, [])))
        for kwargs in ({'fork':True}, {'event':'schedule'}, {'event':'workflow_dispatch'}, {'base':'missing'}, {'head':'f'*40}):
            with self.subTest(kwargs=kwargs):
                result = self.result(**kwargs)
                self.assertFalse(result['docs_only'])
                self.assertTrue(all(r['recommended'] for r in result['groups']))

    def test_retarget_same_head_and_maintained_pushes(self):
        self.git("checkout", "-qb", "feature")
        self.write("README.md", "after\n")
        head = self.commit()
        for target in ("develop", "main", "support/0.1", "unknown"):
            with self.subTest(target=target):
                self.git("checkout", "-qb", "target-" + target, self.base)
                self.write("target.txt", target)
                base = self.commit()
                self.git("merge", "--no-ff", "-qm", "Synthetic merge", "feature")
                merge = self.git("rev-parse", "HEAD")
                result = self.result(base=base, head=head, target=target)
                self.assertEqual(result["checkout"], merge)
                self.assertFalse(result["docs_only"])
                pushed = self.result(event="push", target="", base="", head="")
                self.assertEqual(pushed["checkout"], merge)
                self.assertFalse(pushed["docs_only"])

    def test_validation_inputs_cannot_skip(self):
        inputs = {p.relative_to(plan.ROOT).as_posix()
                  for p in plan.scenario_plan.documentation_files(plan.ROOT)}
        self.assertIn("README.md", inputs)
        self.assertFalse((plan.DOC_CANDIDATES - plan.documentation_consumers(plan.ROOT)) & inputs)

    def test_consumed_document_contract_and_unknown_path_run_checks(self):
        self.write('README.md', 'after\n')
        self.write('tools/read.py', 'from pathlib import Path\nPath("README.md").read_text()\n')
        consumer_base = self.commit()
        self.write('README.md', 'later\n')
        self.commit()
        result = self.result(base=consumer_base)
        self.assertFalse(result['docs_only'])
        self.assertEqual(result['documentation_inputs'], ['README.md'])
        for path in ('SPEC.md','AGENTS.md','new.md'):
            self.write(path, 'content\n')
        self.commit()
        self.assertFalse(self.result()['docs_only'])

    def test_rename_deletion_and_symlink_never_skip(self):
        self.git('mv','README.md','THIRD_PARTY_NOTICES.md')
        self.commit()
        self.assertFalse(self.result()['docs_only'])
        self.git('reset','--hard',self.base)
        (self.root/'README.md').unlink()
        (self.root/'README.md').symlink_to('integration/rows_test.go')
        self.commit()
        self.assertFalse(self.result()['docs_only'])

    def test_executable_mode_and_root_embed_do_not_skip(self):
        # A filesystem chmod is not a mode change where Git ignores the
        # executable bit (core.filemode=false, the Windows default), so the
        # bit is staged in the index and the committed tree mode is checked.
        self.git('config', 'core.filemode', 'false')
        self.write('README.md', 'after\n')
        self.git('add', '--chmod=+x', 'README.md')
        self.commit()
        self.assertEqual(self.git('ls-tree', 'HEAD', 'README.md').split()[0], '100755')
        self.assertEqual(self.git('ls-tree', self.base, 'README.md').split()[0], '100644')
        self.assertFalse(self.result()['docs_only'])
        self.git('reset', '--hard', self.base)
        self.write('main.go', 'package sample\nimport _ "embed"\n//go:embed *.md\nvar docs string\n')
        embed_base = self.commit()
        self.write('README.md', 'embedded change\n')
        self.commit()
        self.assertFalse(self.result(base=embed_base)['docs_only'])

    def test_recommendations_are_role_specific_but_shared_changes_widen(self):
        self.write('internal/proto/mds/test.go','package mds\n')
        self.commit()
        result=self.result()
        self.assertFalse(result['docs_only'])
        self.assertEqual([r['group'] for r in result['groups'] if r['recommended']], ['mds-sessions'])
        self.write('internal/proto/osd/test.go','package osd\n')
        self.commit()
        self.assertEqual([r['group'] for r in self.result()['groups'] if r['recommended']], ['mds-sessions','osd','rbd'])
        self.write('internal/session/shared.go','package session\n')
        self.commit()
        self.assertTrue(all(r['recommended'] for r in self.result()['groups']))

    def test_test_merge_identity_and_unrelated_checkout(self):
        self.git('checkout','-qb','feature')
        self.write('README.md','feature\n')
        head=self.commit()
        self.git('checkout','-qb','target',self.base)
        self.write('internal/session/main.go','package session\n')
        self.commit()
        self.git('merge','--no-ff','-qm','Synthetic test merge','feature')
        result=self.result(head=head)
        self.assertFalse(result['docs_only'])
        self.assertIn('internal/session/main.go',[e['path'] for e in result['changed']])
        result=self.result(head=self.base)
        self.assertIn('Unproven',result['reason'])
        self.assertTrue(all(r['recommended'] for r in result['groups']))

    def test_empty_diff_runs_and_summary_escapes_catalog_data(self):
        self.assertFalse(self.result()['docs_only'])
        result=self.result()
        result['groups'][0]['group']='@user|<img src=x>'
        output=plan.summary(result)
        self.assertNotIn('@user',output)
        self.assertNotIn('<img',output)
        self.assertIn('not a dependency proof',output)

    def test_workflows_fail_open_and_keep_matrix_check_names(self):
        root=plan.ROOT/'.github/workflows'
        basic=(root/'ci.yml').read_text()
        self.assertEqual(basic.count("if: ${{ !cancelled() && needs.changes.outputs.docs_only != 'true' }}"),2)
        quality=(root/'code.yml').read_text()
        for name, end in (('lint','tooling'),('vulnerabilities',None)):
            section=quality.split('  '+name+':\n',1)[1]
            if end: section=section.split('  '+end+':\n',1)[0]
            job_condition=section.split('    steps:',1)[0]
            self.assertNotIn('docs_only',job_condition)
            self.assertIn('Documentation-only policy',section)
            self.assertIn("if: needs.changes.outputs.docs_only != 'true'",section)
        for file in ('release.yml','periodic.yml','ci-command.yml','ci-command-request.yml','native-scenarios.yml','platform-checks.yml'):
            self.assertNotIn('docs_only',(root/file).read_text())

    def test_helper_report_keeps_group_recommendations(self):
        path = 'integration/shared_test.go'
        self.write(path, 'package sample\nfunc shared() { println(1) }\n')
        self.write('integration/rows_test.go', 'package sample\n' +
                   (self.root/'integration/rows_test.go').read_text().replace('{}', '{ shared() }', 1))
        base = self.commit()
        self.write(path, 'package sample\nfunc shared() { println(2) }\n')
        self.commit()
        result = self.result(base=base)
        self.assertTrue(all(row["recommended"] for row in result["groups"]))
        self.assertIn("mon-mgr.aes via shared → TestCeph0Integration", plan.summary(result))
        self.git("mv", path, "integration/moved_test.go")
        self.commit()
        self.assertIn("Unresolved", plan.summary(self.result(base=base)))

    def test_summary_reserves_room_for_chains_and_unresolved_reasons(self):
        result = self.result()
        row = dict(scenario="osd.aes", chain=["shared", "TestCephExampleIntegration"])
        for count, shown in ((1, 1), (60, 25)):
            result["go_impact"] = dict(recommendations=[row] * count, unresolved=["unknown"] * 60)
            summary = plan.summary(result)
            self.assertEqual(summary.count("osd.aes via shared → TestCephExampleIntegration"), shown)
            self.assertEqual(summary.count("Unresolved — unknown"), 50 - shown)
            self.assertIn("%d more recommendations and %d more unresolved entries"
                          % (count - shown, 10 + shown), summary)


if __name__=='__main__':
    unittest.main()
