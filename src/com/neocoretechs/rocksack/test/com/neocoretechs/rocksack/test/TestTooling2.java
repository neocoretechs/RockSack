package com.neocoretechs.rocksack.test;

import com.neocoretechs.rocksack.CompareAndSerialize;
import com.neocoretechs.rocksack.ComparisonOrderField;
import com.neocoretechs.rocksack.ComparisonOrderMethod;
/**
 * Basic annotation tooling for RockSack to generate the necessary fields and methods for
 * storage and retrieval under the java.lang.Comparable interface as used throughout the language.
 * The ordering of the keys is defined here as the order in which they appear: i,j, and l. We
 * demonstrate method and field access and generate compareTo method and Externalizable interface
 * implementation with SerialUID. No modifications will affect the operation of the original class.
 * The original class will be backed up as TestTooling2.bak before modification.
 * {@link CompareAndSerialize} annotation to designate the class as toolable. The {@link ComparisonOrderField} and
 * {@link ComparisonOrderMethod}. {@link com.neocoretechs.rocksack.ClassToolOld}
 */
@CompareAndSerialize
public class TestTooling2 implements Comparable<TestTooling2>, java.io.Externalizable {
	@ComparisonOrderField
	private int i;
	@ComparisonOrderField
	private String j;
	private String l;
	private double d;
	@ComparisonOrderMethod
	public String getL() {
		return l;
	}
	@ComparisonOrderMethod
	public double getD() {
		return d;
	}
	public void setD(double d) {
		this.d = d;
	}
	public void setL(String l) {
		this.l = l;
	}
	public TestTooling2(int key1, String key2, String key3) {
		this.i = key1;
		this.j = key2;
		this.l = key3;
	}

    private static final long serialVersionUID = 1L;

    public TestTooling2() {}

    @Override
    public int compareTo(TestTooling2 o) {
        if (o == null) return 1;
        int c;
        c = Integer.compare(this.i, o.i);
        if (c != 0) return c;
        c = java.util.Objects.compare(this.j, o.j, java.util.Comparator.nullsFirst(java.util.Comparator.naturalOrder()));
        if (c != 0) return c;
        c = java.util.Objects.compare(this.getL(), o.getL(), java.util.Comparator.nullsFirst(java.util.Comparator.naturalOrder()));
        if (c != 0) return c;
        c = Double.compare(this.getD(), o.getD());
        if (c != 0) return c;
        return 0;
    }

    @Override
    public void writeExternal(java.io.ObjectOutput out) throws java.io.IOException {
        out.writeInt(this.i);
        out.writeObject(this.j);
        out.writeObject(this.l);
        out.writeDouble(this.d);
    }

    @Override
    public void readExternal(java.io.ObjectInput in) throws java.io.IOException, ClassNotFoundException {
        this.i = in.readInt();
        this.j = (java.lang.String) in.readObject();
        this.l = (java.lang.String) in.readObject();
        this.d = in.readDouble();
    }
}
