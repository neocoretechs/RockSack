package com.neocoretechs.rocksack;

import java.io.ByteArrayOutputStream;
import java.io.OutputStream;
import java.net.URI;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;

import javax.lang.model.element.TypeElement;
import javax.lang.model.element.VariableElement;
import javax.lang.model.type.TypeMirror;
import javax.lang.model.element.AnnotationMirror;
import javax.lang.model.element.Element;
import javax.lang.model.element.ElementKind;
import javax.lang.model.element.ExecutableElement;
import javax.lang.model.element.Modifier;

import javax.tools.DiagnosticCollector;
import javax.tools.FileObject;
import javax.tools.ForwardingJavaFileManager;
import javax.tools.JavaCompiler;
import javax.tools.JavaFileManager;
import javax.tools.JavaFileObject;
import javax.tools.SimpleJavaFileObject;
import javax.tools.StandardJavaFileManager;
import javax.tools.ToolProvider;

import com.sun.source.tree.ClassTree;
import com.sun.source.tree.CompilationUnitTree;
import com.sun.source.tree.Tree;
import com.sun.source.tree.VariableTree;
import com.sun.source.tree.MethodTree;

import com.sun.source.util.Trees;
import com.sun.source.util.JavacTask;
import com.sun.source.util.SourcePositions;
import com.sun.source.util.TreePath;
/**
 * Class to use annotation tooling for RockSack to generate the necessary fields and methods for
 * storage and retrieval under the java.lang.Comparable interface as used throughout the language.
 * The ordering of the keys is defined here as by the annotation order fields. We use the
 * {@link CompareAndSerialize} annotation to designate the class as toolable. The {@link ComparisonOrderField} and
 * {@link ComparisonOrderMethod}.We generate compareTo method and Serializable interface
 * implementation with SerialUID. No modifications will affect the operation of the original class.
 * {@link com.neocoretechs.rocksack.test.TestTooling1}
 * {@link com.neocoretechs.rocksack.test.TestTooling2}
 * If we generate a serialVersionUID we add a default constructor as well.<p>
 * Command line is java -cp rockcksdb.jar;rocksack.jar com.neocoretechs.rocksack.ClassTool yourjavaclass.java
 * <p>
 * The output source and classfile will mirror the directory structure of the input based on the current directory. 
 * @author Jonathan Groff Copyright (C) NeoCoreTechs 2023
 *
 */
public class ClassTool {

	record KeyTarget(String expr, TypeMirror type, int order, int declIndex) {}
	record FieldInfo(String name, TypeMirror type) {}

	public static void processFile(Path sourceFile, Path outSrcDir, Path outClassDir) throws Exception {
		String rawSource = Files.readString(sourceFile);
		JavaCompiler compiler = ToolProvider.getSystemJavaCompiler();
		DiagnosticCollector<JavaFileObject> diagnostics = new DiagnosticCollector<>();
		StandardJavaFileManager stdManager = compiler.getStandardFileManager(diagnostics, null, null);

		// Include current classpath so @CompareAndSerialize, etc. resolve during analyze()
		List<String> options = List.of("--release", "25", "-classpath", System.getProperty("java.class.path"));
		JavaFileObject fileObj = stdManager.getJavaFileObjects(sourceFile).iterator().next();

		JavacTask task = (JavacTask) compiler.getTask(null, stdManager, diagnostics, options, null, List.of(fileObj));
		CompilationUnitTree unit = task.parse().iterator().next();
		task.analyze();

		Trees trees = Trees.instance(task);
		SourcePositions positions = trees.getSourcePositions();

		String pkgName = unit.getPackageName() != null ? unit.getPackageName().toString() : "";
		StringBuilder rewritten = new StringBuilder(rawSource);

		for (Tree typeDecl : unit.getTypeDecls()) {
			if (!(typeDecl instanceof ClassTree clazz)) continue;

			TypeElement classElem = (TypeElement) trees.getElement(TreePath.getPath(unit, clazz));
			if (classElem == null || !hasAnnotation(classElem, CompareAndSerialize.class.getName())) {
				continue;
			}

			String simpleName = clazz.getSimpleName().toString();
			List<KeyTarget> keys = new ArrayList<>();
			List<FieldInfo> serializableFields = new ArrayList<>();
			boolean hasNoArgCtor = false;
			int declCounter = 0;

			for (Tree member : clazz.getMembers()) {
				TreePath memberPath = TreePath.getPath(unit, member);
				Element elem = trees.getElement(memberPath);
				if (elem == null) continue;

				if (member instanceof VariableTree varTree && elem instanceof VariableElement fieldElem) {
					Set<Modifier> mods = fieldElem.getModifiers();
					if (!mods.contains(Modifier.STATIC) && !mods.contains(Modifier.TRANSIENT)) {
						serializableFields.add(new FieldInfo(fieldElem.getSimpleName().toString(), fieldElem.asType()));
					}
					Integer order = getAnnotationOrder(fieldElem, ComparisonOrderField.class.getName());
					if (order != null) {
						keys.add(new KeyTarget(fieldElem.getSimpleName().toString(), fieldElem.asType(), order, declCounter++));
					}
				} else if (member instanceof MethodTree methodTree && elem instanceof ExecutableElement execElem) {
					if (execElem.getKind() == ElementKind.CONSTRUCTOR && execElem.getParameters().isEmpty()) {
						hasNoArgCtor = true;
					}
					Integer order = getAnnotationOrder(execElem, ComparisonOrderMethod.class.getName());
					if (order != null) {
						keys.add(new KeyTarget(execElem.getSimpleName().toString() + "()", execElem.getReturnType(), order, declCounter++));
					}
				}
			}

			// Sort by explicit order(), breaking ties (such as default 0) by declaration order
			keys.sort(Comparator.comparingInt(KeyTarget::order).thenComparingInt(KeyTarget::declIndex));

			// Calculate insertion points (apply bottom-to-top to preserve offsets)
			long classEnd = positions.getEndPosition(unit, clazz);
			int bodyInsertPos = (int) classEnd - 1;

			int classStart = (int) positions.getStartPosition(unit, clazz);
			int openBracePos = rawSource.indexOf('{', classStart);

			String generatedBody = generateMethods(simpleName, keys, serializableFields, !hasNoArgCtor);

			// 1. Insert generated fields, constructors, and methods before closing '}'
			rewritten.insert(bodyInsertPos, "\n" + generatedBody + "\n");

			// 2. Insert interfaces before opening '{'
			String implClause = clazz.getImplementsClause().isEmpty()
					? " implements Comparable<" + simpleName + ">, java.io.Externalizable "
							: ", Comparable<" + simpleName + ">, java.io.Externalizable ";
			rewritten.insert(openBracePos, implClause);
		}

		String finalSource = rewritten.toString();
		String fullClassName = pkgName.isEmpty() ? sourceFile.getFileName().toString().replace(".java", "")
				: pkgName + "." + sourceFile.getFileName().toString().replace(".java", "");

		// Backup original file as .bak
		Files.copy(sourceFile, sourceFile.resolveSibling(sourceFile.getFileName() + ".bak"), StandardCopyOption.REPLACE_EXISTING);

		// Compile rewritten source in-memory and persist both .java and .class
		compileAndSave(compiler, stdManager, fullClassName, finalSource, outSrcDir, outClassDir);
	}

	private static String generateMethods(String className, List<KeyTarget> keys, List<FieldInfo> fields, boolean addNoArgCtor) {
		StringBuilder sb = new StringBuilder();
		sb.append("    private static final long serialVersionUID = 1L;\n\n");

		if (addNoArgCtor) {
			sb.append("    public ").append(className).append("() {}\n\n");
		}

		// compareTo
		sb.append("    @Override\n    public int compareTo(").append(className).append(" o) {\n");
		sb.append("        if (o == null) return 1;\n");
		sb.append("        int c;\n");
		for (KeyTarget k : keys) {
			sb.append("        c = ").append(generateComparisonExpr(k)).append(";\n");
			sb.append("        if (c != 0) return c;\n");
		}
		sb.append("        return 0;\n    }\n\n");

		// writeExternal
		sb.append("    @Override\n    public void writeExternal(java.io.ObjectOutput out) throws java.io.IOException {\n");
		for (FieldInfo f : fields) {
			sb.append("        ").append(generateWriteStmt(f)).append("\n");
		}
		sb.append("    }\n\n");

		// readExternal
		sb.append("    @Override\n    public void readExternal(java.io.ObjectInput in) throws java.io.IOException, ClassNotFoundException {\n");
		for (FieldInfo f : fields) {
			sb.append("        ").append(generateReadStmt(f)).append("\n");
		}
		sb.append("    }");

		return sb.toString();
	}

	private static String generateComparisonExpr(KeyTarget k) {
		return switch (k.type().getKind()) {
		case INT -> "Integer.compare(this." + k.expr() + ", o." + k.expr() + ")";
		case LONG -> "Long.compare(this." + k.expr() + ", o." + k.expr() + ")";
		case DOUBLE -> "Double.compare(this." + k.expr() + ", o." + k.expr() + ")";
		case FLOAT -> "Float.compare(this." + k.expr() + ", o." + k.expr() + ")";
		case BOOLEAN -> "Boolean.compare(this." + k.expr() + ", o." + k.expr() + ")";
		case SHORT -> "Short.compare(this." + k.expr() + ", o." + k.expr() + ")";
		case BYTE -> "Byte.compare(this." + k.expr() + ", o." + k.expr() + ")";
		case CHAR -> "Character.compare(this." + k.expr() + ", o." + k.expr() + ")";
		default -> "java.util.Objects.compare(this." + k.expr() + ", o." + k.expr()
		+ ", java.util.Comparator.nullsFirst(java.util.Comparator.naturalOrder()))";
		};
	}

	private static String generateWriteStmt(FieldInfo f) {
		return switch (f.type().getKind()) {
		case INT -> "out.writeInt(this." + f.name() + ");";
		case LONG -> "out.writeLong(this." + f.name() + ");";
		case DOUBLE -> "out.writeDouble(this." + f.name() + ");";
		case FLOAT -> "out.writeFloat(this." + f.name() + ");";
		case BOOLEAN -> "out.writeBoolean(this." + f.name() + ");";
		case SHORT -> "out.writeShort(this." + f.name() + ");";
		case BYTE -> "out.writeByte(this." + f.name() + ");";
		case CHAR -> "out.writeChar(this." + f.name() + ");";
		default -> "out.writeObject(this." + f.name() + ");";
		};
	}

	private static String generateReadStmt(FieldInfo f) {
		return switch (f.type().getKind()) {
		case INT -> "this." + f.name() + " = in.readInt();";
		case LONG -> "this." + f.name() + " = in.readLong();";
		case DOUBLE -> "this." + f.name() + " = in.readDouble();";
		case FLOAT -> "this." + f.name() + " = in.readFloat();";
		case BOOLEAN -> "this." + f.name() + " = in.readBoolean();";
		case SHORT -> "this." + f.name() + " = in.readShort();";
		case BYTE -> "this." + f.name() + " = in.readByte();";
		case CHAR -> "this." + f.name() + " = in.readChar();";
		default -> "this." + f.name() + " = (" + f.type().toString() + ") in.readObject();";
		};
	}

	private static boolean hasAnnotation(Element elem, String fqcn) {
		return elem.getAnnotationMirrors().stream()
				.anyMatch(am -> ((TypeElement) am.getAnnotationType().asElement()).getQualifiedName().contentEquals(fqcn));
	}


	private static Integer getAnnotationOrder(Element elem, String fqcn) {
		for (AnnotationMirror am : elem.getAnnotationMirrors()) {
			if (((TypeElement) am.getAnnotationType().asElement()).getQualifiedName().contentEquals(fqcn)) {
				for (var entry : am.getElementValues().entrySet()) {
					if (entry.getKey().getSimpleName().contentEquals("order")) {
						return (Integer) entry.getValue().getValue();
					}
				}
				return 0; // Default value when order is omitted
			}
		}
		return null;
	}
	private static void compileAndSave(JavaCompiler compiler, StandardJavaFileManager stdManager,
			String fullClassName, String finalSource,
			Path outSrcDir, Path outClassDir) throws Exception {
		DiagnosticCollector diagnostics = new DiagnosticCollector<>();
		Map<String, ByteArrayOutputStream> bytecodeMap = new HashMap<>();
		JavaFileManager memManager = new ForwardingJavaFileManager<>(stdManager) {
			@Override
			public JavaFileObject getJavaFileForOutput(Location loc, String name, JavaFileObject.Kind kind, FileObject sibling) {
				ByteArrayOutputStream baos = new ByteArrayOutputStream();
				bytecodeMap.put(name, baos);
				return new SimpleJavaFileObject(URI.create("mem:///" + name.replace('.', '/') + kind.extension), kind) {
					@Override
					public OutputStream openOutputStream() { return baos; }
				};
			}
		};
		JavaFileObject srcObj = new SimpleJavaFileObject(
				URI.create("string:///" + fullClassName.replace('.', '/') + ".java"), JavaFileObject.Kind.SOURCE) {
			@Override
			public CharSequence getCharContent(boolean ignoreEncodingErrors) { return finalSource; }
		};
		List options = List.of("--release", "25", "-classpath", System.getProperty("java.class.path"));
		if (!compiler.getTask(null, memManager, diagnostics, options, null, List.of(srcObj)).call()) {
			throw new RuntimeException("Compilation failed:\n" + diagnostics.getDiagnostics());
		}
		Path javaOut = outSrcDir.resolve(fullClassName.replace('.', '/') + ".java");
		Files.createDirectories(javaOut.getParent());
		Files.writeString(javaOut, finalSource);
		for (var entry : bytecodeMap.entrySet()) {
			Path classOut = outClassDir.resolve(entry.getKey().replace('.', '/') + ".class");
			Files.createDirectories(classOut.getParent());
			Files.write(classOut, entry.getValue().toByteArray());
		}
	}

	public static void main(String[] args) throws Exception {
		Path file = Path.of(args[0]);
		Path outSrcDir = file.getParent();
		processFile(file, outSrcDir, outSrcDir);
		
	}
	/*
### Generated Output for `TestTooling2`
When run on your `TestTooling2` example, `ClassTool` produces:
	 * **Key Order:** `i` (`int`), `j` (`String`), `getL()` (`String`), `getD()` (`double`)—preserving declaration order because all four default to `order = 0`.
	 * **Injected Header:** `public class TestTooling2 implements Comparable<TestTooling2>, java.io.Externalizable {`
	 * **Injected Members:** `serialVersionUID = 1L`, `public TestTooling2() {}`, `compareTo(TestTooling2 o)`, `writeExternal(ObjectOutput out)`, and `readExternal(ObjectInput in)`.
	 */

	/*
One Edge Case to Guard Against
If someone annotates a @ComparisonOrderMethod that takes parameters or returns void, this.methodName() will fail during the compilation step. You can validate that during the AST scan:
java
if (order != null) {
    if (!execElem.getParameters().isEmpty() || execElem.getReturnType().getKind() == TypeKind.VOID) {
        throw new IllegalArgumentException("@ComparisonOrderMethod requires a non-void, zero-arg method: " + execElem.getSimpleName());
    }
    keys.add(new KeyTarget(execElem.getSimpleName().toString() + "()", execElem.getReturnType(), order, declCounter++));
}
	 */
	/*
1. this.getL() and o.getL() are both evaluated and passed as the first two arguments to Objects.compare(a, b, comparator).
2. If both return null, Objects.compare immediately returns 0 without calling the comparator.
3. If one returns null and the other is non-null, Comparator.nullsFirst(...) orders the null value before the non-null value (-1 or 1) without throwing a NullPointerException.
4. If both return non-null values (like two Strings), Comparator.naturalOrder() invokes this.getL().compareTo(o.getL()).
	 */

	/*
To enforce that boundary cleanly at compile/tool time inside ClassTool, you can add a quick type check during the analyze() phase so invalid return types fail with a clear diagnostic message instead of a confusing javac error later:
	 */
	private static void validateComparableType(Trees trees, JavacTask task, TypeMirror type, String targetName) {
		if (type.getKind().isPrimitive()) return;

		var elements = task.getElements();
		var types = task.getTypes();
		TypeElement comparableElem = elements.getTypeElement("java.lang.Comparable");
		// Check raw Comparable assignability (covers String, Integer, UUID, custom Comparable<T>, etc.)
		TypeMirror rawComparable = types.erasure(comparableElem.asType());

		if (!types.isAssignable(types.erasure(type), rawComparable)) {
			throw new IllegalArgumentException(
					"Comparison target '" + targetName + "' returns " + type + ", which does not implement Comparable.");
		}
	}

}
