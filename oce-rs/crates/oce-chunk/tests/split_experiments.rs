//! 实验开关 `CHUNK_JAVA_METHOD_SPLIT` / `CHUNK_VUE_SCRIPT_SPLIT` 的测试：
//! 关闭时切块结果与不设开关逐位相同；打开后按成员 / 声明切分，且仍满足全部切块不变量。

use std::path::Path;
use std::sync::Arc;

use oce_chunk::build_chunker;
use oce_chunk::spans::split_lines;
use oce_config::ChunkingSettings;
use oce_core::Chunk;
use oce_core::ports::Chunker;

fn default_router() -> Arc<dyn Chunker> {
    build_chunker(&ChunkingSettings::default())
}

fn java_on() -> Arc<dyn Chunker> {
    build_chunker(&ChunkingSettings {
        java_method_split: true,
        ..ChunkingSettings::default()
    })
}

fn vue_on() -> Arc<dyn Chunker> {
    build_chunker(&ChunkingSettings {
        vue_script_split: true,
        ..ChunkingSettings::default()
    })
}

/// 块文本 == 行区间原文、升序不重叠、不超 6000 字符。
fn assert_invariants(chunks: &[Chunk], content: &str, label: &str) {
    let lines = split_lines(content);
    let mut prev_end = 0u32;
    for c in chunks {
        assert!(
            c.start_line >= 1 && c.end_line >= c.start_line,
            "{label}: {c:?}"
        );
        assert!(c.end_line as usize <= lines.len(), "{label}: 越界 {c:?}");
        let expected = lines[c.start_line as usize - 1..c.end_line as usize].join("\n");
        assert_eq!(c.content, expected, "{label}: 文本与行区间不一致");
        assert!(c.start_line > prev_end, "{label}: 区间重叠或乱序 {c:?}");
        assert!(c.content.chars().count() <= 6000, "{label}: 超预算");
        prev_end = c.end_line;
    }
}

fn same_chunks(a: &[Chunk], b: &[Chunk], label: &str) {
    assert_eq!(a.len(), b.len(), "{label}: 块数不同");
    for (x, y) in a.iter().zip(b) {
        assert_eq!(
            (x.start_line, x.end_line, &x.content_hash, &x.chunk_type),
            (y.start_line, y.end_line, &y.content_hash, &y.chunk_type),
            "{label}"
        );
        assert_eq!(x, y, "{label}");
    }
}

/// 约 500 个非空白字符的带 javadoc 与注解的方法。
fn java_method(i: usize) -> String {
    let mut s = format!(
        "    /** Javadoc for handleOrder{i}. */\n    @GetMapping(\"/o{i}\")\n    public String handleOrder{i}(int a) {{\n"
    );
    for j in 0..18 {
        s.push_str(&format!("        int v{j} = compute(a, {j}) + {i};\n"));
    }
    s.push_str(&format!("        return \"done{i}\";\n    }}\n\n"));
    s
}

fn java_class(methods: usize) -> String {
    let mut s = String::from(
        "package demo;\n\nimport org.springframework.stereotype.Service;\n\n@Service\npublic class OrderService extends BaseService {\n\n    private final Repo repo;\n\n",
    );
    for i in 0..methods {
        s.push_str(&java_method(i));
    }
    s.push_str("}\n");
    s
}

fn chunk_containing<'a>(chunks: &'a [Chunk], needle: &str) -> &'a Chunk {
    let hit: Vec<_> = chunks
        .iter()
        .filter(|c| c.content.contains(needle))
        .collect();
    assert_eq!(hit.len(), 1, "{needle} 应恰好出现在一个块里");
    hit[0]
}

#[test]
fn 关闭开关时与默认逐位相同() {
    let off = build_chunker(&ChunkingSettings {
        java_method_split: false,
        vue_script_split: false,
        ..ChunkingSettings::default()
    });
    let def = default_router();
    let py = "class A:\n    def m(self):\n        return 1\n\n".repeat(200);
    let ts = "export function f(a: number) {\n  return a + 1\n}\n\n".repeat(200);
    let md = format!(
        "# T\n\n{}\n## U\n\n{}",
        "text line\n".repeat(80),
        "more\n".repeat(80)
    );
    let vue = format!(
        "<template>\n<div>x</div>\n</template>\n<script>\nexport default {{ methods: {{ {} }} }}\n</script>\n<style>\n.a {{ }}\n</style>\n",
        (0..40)
            .map(|i| format!("m{i}() {{ return {i} }},\n"))
            .collect::<String>()
    );
    let files = [
        ("A.java", java_class(8)),
        ("B.java", java_class(1)),
        ("a.py", py),
        ("a.ts", ts),
        ("a.md", md),
        ("C.vue", vue),
    ];
    for (path, src) in &files {
        same_chunks(&off.chunk(src, path), &def.chunk(src, path), path);
    }
}

#[test]
fn 开关打开时非java非vue语言逐位不变() {
    let on = build_chunker(&ChunkingSettings {
        java_method_split: true,
        vue_script_split: true,
        ..ChunkingSettings::default()
    });
    let def = default_router();
    let py = "class A:\n    def m(self):\n        return 1\n\n".repeat(200);
    let ts = "export function f(a: number) {\n  return a + 1\n}\n\n".repeat(200);
    let rs = "impl S {\n    fn a(&self) -> i32 {\n        1\n    }\n}\n".repeat(80);
    let svelte = "<script>\nlet a = 1;\nfunction f() { return a }\n</script>\n\n<h1>{a}</h1>\n";
    for (path, src) in [
        ("a.py", py.as_str()),
        ("a.ts", ts.as_str()),
        ("a.rs", rs.as_str()),
        ("a.svelte", svelte),
    ] {
        same_chunks(&on.chunk(src, path), &def.chunk(src, path), path);
    }
}

#[test]
fn java小类开关打开后仍整体保留() {
    let src = java_class(1);
    let on = java_on().chunk(&src, "A.java");
    let off = default_router().chunk(&src, "A.java");
    // 小类（不超过窗口）不展开，也没有 scope。
    let tiny = "public class T {\n    int a;\n    int f() { return a; }\n}\n";
    same_chunks(
        &java_on().chunk(tiny, "T.java"),
        &default_router().chunk(tiny, "T.java"),
        "tiny",
    );
    assert_invariants(&on, &src, "一方法类");
    same_chunks(&on, &off, "一方法类");
}

#[test]
fn java多方法类按成员切分且带类签名() {
    let src = java_class(6);
    let off = default_router().chunk(&src, "OrderService.java");
    assert_eq!(off.len(), 1, "默认：约 3000 非空白字符的类整体保留");
    let on = java_on().chunk(&src, "OrderService.java");
    assert!(on.len() >= 2, "开关打开后应切开：{}", on.len());
    assert_invariants(&on, &src, "多方法类");

    // 首块带类头（注解与声明），之后每块有类签名 scope。
    assert!(on[0].content.contains("@Service"));
    assert!(on[0].content.contains("public class OrderService"));
    assert!(on[0].scope.is_none());
    for c in &on[1..] {
        let scope = c.scope.as_deref().expect("类内片段应带 scope");
        assert_eq!(scope, "public class OrderService extends BaseService");
    }
    // 方法边界：注解与 javadoc 跟着各自的方法，方法体不被拦腰切开。
    for i in 0..6 {
        let c = chunk_containing(&on, &format!("Javadoc for handleOrder{i}."));
        assert!(c.content.contains(&format!("@GetMapping(\"/o{i}\")")));
        assert!(
            c.content
                .contains(&format!("public String handleOrder{i}(int a) {{"))
        );
        assert!(c.content.contains(&format!("return \"done{i}\";")));
    }
    // 全部内容仍被覆盖：所有方法名都能在某个块里找到。
    let joined: String = on.iter().map(|c| c.content.as_str()).collect();
    for i in 0..6 {
        assert!(joined.contains(&format!("handleOrder{i}(int a)")));
    }
}

#[test]
fn java内部类与接口() {
    let mut inner =
        String::from("public class Outer {\n    int x;\n\n    public static class Inner {\n");
    for i in 0..5 {
        inner.push_str(&java_method(i));
    }
    inner.push_str("    }\n\n");
    for i in 5..8 {
        inner.push_str(&java_method(i));
    }
    inner.push_str("}\n");
    let on = java_on().chunk(&inner, "Outer.java");
    assert_invariants(&on, &inner, "内部类");
    let in_inner = chunk_containing(&on, "return \"done3\";");
    let scope = in_inner.scope.as_deref().unwrap_or("");
    assert!(scope.contains("public class Outer"), "{scope}");
    assert!(scope.contains("Inner"), "{scope}");
    let in_outer = chunk_containing(&on, "return \"done7\";");
    assert_eq!(in_outer.scope.as_deref(), Some("public class Outer"));

    let mut iface = String::from("public interface Handler {\n");
    for i in 0..6 {
        iface.push_str(&java_method(i).replace("public String", "default String"));
    }
    iface.push_str("}\n");
    let on = java_on().chunk(&iface, "Handler.java");
    assert!(on.len() >= 2);
    assert_invariants(&on, &iface, "接口");
    assert_eq!(on[1].scope.as_deref(), Some("public interface Handler"));
}

#[test]
fn java超长方法仍按预算切开() {
    let mut src = String::from("public class Big {\n    public void hugeMethod(int a) {\n");
    for j in 0..400 {
        src.push_str(&format!(
            "        int v{j} = compute(a, {j}) + other({j});\n"
        ));
    }
    src.push_str("    }\n\n    public int tail() {\n        return 1;\n    }\n}\n");
    let on = java_on().chunk(&src, "Big.java");
    assert!(on.len() >= 3);
    assert_invariants(&on, &src, "超长方法");
    let mid = &on[on.len() / 2];
    let scope = mid.scope.as_deref().unwrap_or("");
    assert!(scope.contains("public class Big"), "{scope}");
    assert!(scope.contains("hugeMethod"), "{scope}");
    assert!(
        chunk_containing(&on, "public int tail()")
            .content
            .contains("return 1;")
    );
}

#[test]
fn java不改变scope关闭时的其他语言() {
    // scope 关闭、java 开关打开：只有类内片段带 scope（上面已断言）；普通 py 无 scope。
    let py = "class A:\n    def m(self):\n        return 1\n\n".repeat(200);
    assert!(
        java_on()
            .chunk(&py, "a.py")
            .iter()
            .all(|c| c.scope.is_none())
    );
}

fn vue_options(methods: usize) -> String {
    let mut s = String::from(
        "<template>\n  <div class=\"page\">\n    <el-button @click=\"onSubmit\">提交</el-button>\n  </div>\n</template>\n\n<script>\nimport api from '@/api'\n\nexport default {\n  name: 'OrderPage',\n  data() {\n    return { form: {}, loading: false }\n  },\n  methods: {\n",
    );
    for i in 0..methods {
        s.push_str(&format!("    async onAction{i}(row) {{\n"));
        for j in 0..16 {
            s.push_str(&format!("      const r{j} = await api.call{i}(row, {j})\n"));
        }
        s.push_str(&format!("      this.loading = {i} > 0\n    }},\n"));
    }
    s.push_str("  },\n}\n</script>\n\n<style scoped>\n.page { color: red; }\n</style>\n");
    s
}

fn types(chunks: &[Chunk]) -> Vec<String> {
    chunks
        .iter()
        .map(|c| c.chunk_type.clone().unwrap_or_default())
        .collect()
}

#[test]
fn vue_options_api按方法切分() {
    let src = vue_options(6);
    let off = default_router().chunk(&src, "Order.vue");
    assert_eq!(types(&off), ["vue:template+script", "vue:style"]);
    let on = vue_on().chunk(&src, "Order.vue");
    assert_invariants(&on, &src, "options");
    let t = types(&on);
    assert_eq!(t[0], "vue:template");
    assert_eq!(t.last().map(String::as_str), Some("vue:style"));
    assert!(
        t.iter().filter(|x| *x == "vue:script").count() >= 2,
        "{t:?}"
    );
    // 样式段与旧行为一致。
    assert_eq!(on.last(), off.last());
    // script 首块含开头标签，末块含结束标签。
    let scripts: Vec<_> = on
        .iter()
        .filter(|c| c.chunk_type.as_deref() == Some("vue:script"))
        .collect();
    assert!(scripts[0].content.starts_with("<script>"));
    assert!(
        scripts
            .last()
            .is_some_and(|c| c.content.ends_with("</script>"))
    );
    // 每个方法（声明 + 方法体末行）落在同一块。
    for i in 0..6 {
        let c = chunk_containing(&on, &format!("async onAction{i}(row) {{"));
        assert!(c.content.contains(&format!("this.loading = {i} > 0")));
    }
}

#[test]
fn vue_composition_api与script_setup_ts() {
    let mut src = String::from(
        "<template>\n  <form @submit.prevent=\"onSubmit\">\n    <input v-model=\"name\" />\n  </form>\n</template>\n\n<script setup lang=\"ts\">\nimport { ref } from 'vue'\nimport type { Order } from '@/types'\n\ninterface Props {\n  id: number\n}\nconst props = defineProps<Props>()\nconst name = ref<string>('')\n\n",
    );
    for i in 0..6 {
        src.push_str(&format!(
            "const handler{i} = async (o: Order): Promise<void> => {{\n"
        ));
        for j in 0..16 {
            src.push_str(&format!("  const r{j}: number = await load{i}(o, {j})\n"));
        }
        src.push_str(&format!("  console.log('end{i}')\n}}\n\n"));
    }
    src.push_str("async function onSubmit(): Promise<void> {\n  await handler0({} as Order)\n  console.log(props.id)\n}\n</script>\n");
    let on = vue_on().chunk(&src, "Form.vue");
    assert_invariants(&on, &src, "setup ts");
    assert_eq!(on[0].chunk_type.as_deref(), Some("vue:template"));
    assert!(on.len() >= 3);
    for i in 0..6 {
        let c = chunk_containing(&on, &format!("const handler{i} = async"));
        assert!(c.content.contains(&format!("console.log('end{i}')")));
    }
    let c = chunk_containing(&on, "async function onSubmit()");
    assert!(c.content.contains("console.log(props.id)"));
    assert!(c.content.ends_with("</script>"));
    assert!(on[1].content.starts_with("<script setup lang=\"ts\">"));
}

#[test]
fn vue_template很长script很短() {
    let rows: String = (0..120)
        .map(|i| format!("    <el-table-column prop=\"field{i}\" label=\"字段{i}\" />\n"))
        .collect();
    let src = format!(
        "<template>\n  <el-table>\n{rows}  </el-table>\n</template>\n\n<script setup>\nconst a = 1\n</script>\n"
    );
    let on = vue_on().chunk(&src, "T.vue");
    assert_invariants(&on, &src, "长 template");
    let t = types(&on);
    assert!(
        t.iter().all(|x| x == "vue:template" || x == "vue:script"),
        "{t:?}"
    );
    assert_eq!(t.last().map(String::as_str), Some("vue:script"));
    assert_eq!(
        on.last().map(|c| c.content.as_str()),
        Some("<script setup>\nconst a = 1\n</script>")
    );
}

#[test]
fn vue_script很长template很短且其余形态回落整段() {
    let body: String = (0..60)
        .map(|i| format!("function f{i}(a) {{\n  const x = a + {i}\n  return x * 2 + {i}\n}}\n\n"))
        .collect();
    let src = format!("<template>\n<div/>\n</template>\n<script>\n{body}</script>\n");
    let on = vue_on().chunk(&src, "L.vue");
    assert_invariants(&on, &src, "长 script");
    assert_eq!(on[0].chunk_type.as_deref(), Some("vue:template"));
    assert!(on.len() >= 3);
    // 函数声明与函数体不被切开。
    for i in 0..60 {
        let c = chunk_containing(&on, &format!("function f{i}(a) {{"));
        assert!(c.content.contains(&format!("return x * 2 + {i}")));
    }
    // 标签与代码同行：沿用整段。
    let one = "<template>\n<div/>\n</template>\n<script>export default {}</script>\n";
    let chunks = vue_on().chunk(one, "O.vue");
    assert_eq!(types(&chunks), ["vue:template", "vue:script"]);
    assert_invariants(&chunks, one, "单行 script");
}

fn walk(dir: &Path, out: &mut Vec<std::path::PathBuf>) {
    let Ok(rd) = std::fs::read_dir(dir) else {
        return;
    };
    let mut entries: Vec<_> = rd.flatten().map(|e| e.path()).collect();
    entries.sort();
    for p in entries {
        if p.is_dir() {
            walk(&p, out);
        } else {
            out.push(p);
        }
    }
}

/// 在真实语料上统计开关打开前后的片段数：返回报告文本。
pub fn corpus_report(dir: &Path) -> String {
    let (off, java, vue) = (default_router(), java_on(), vue_on());
    let mut files = Vec::new();
    walk(dir, &mut files);
    let (mut jf, mut j0, mut j1, mut vf, mut v0, mut v1) = (0, 0, 0, 0, 0, 0);
    let (mut jchars0, mut jchars1) = (0usize, 0usize);
    for p in files {
        let ext = p.extension().and_then(|e| e.to_str()).unwrap_or("");
        let Ok(src) = std::fs::read_to_string(&p) else {
            continue;
        };
        let path = p.to_string_lossy().to_string();
        match ext {
            "java" => {
                let a = off.chunk(&src, &path);
                let b = java.chunk(&src, &path);
                jf += 1;
                j0 += a.len();
                j1 += b.len();
                jchars0 += a.iter().map(|c| c.content.len()).sum::<usize>();
                jchars1 += b.iter().map(|c| c.content.len()).sum::<usize>();
                assert_invariants(&b, &src, &path);
            }
            "vue" => {
                let a = off.chunk(&src, &path);
                let b = vue.chunk(&src, &path);
                vf += 1;
                v0 += a.len();
                v1 += b.len();
                assert_invariants(&b, &src, &path);
            }
            _ => {}
        }
    }
    format!(
        "java 文件 {jf}：片段 {j0} -> {j1}（x{:.3}），正文字节 {jchars0} -> {jchars1}；vue 文件 {vf}：片段 {v0} -> {v1}（x{:.3}）",
        j1 as f64 / j0.max(1) as f64,
        v1 as f64 / v0.max(1) as f64
    )
}

/// 手动统计：`OCE_CHUNK_STATS_DIR=<语料目录> cargo test -p oce-chunk --test split_experiments -- --ignored --nocapture`。
#[test]
#[ignore]
fn 语料片段数统计() {
    let Ok(dir) = std::env::var("OCE_CHUNK_STATS_DIR") else {
        return;
    };
    println!("{}", corpus_report(Path::new(&dir)));
}
