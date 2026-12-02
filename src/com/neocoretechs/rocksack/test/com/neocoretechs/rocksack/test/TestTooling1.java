package com.neocoretechs.rocksack.test;

import com.neocoretechs.rocksack.CompareAndSerialize;
import com.neocoretechs.rocksack.ComparisonOrderField;
import com.neocoretechs.rocksack.ComparisonOrderMethod;
/**
* Basic annotation tooling for RockSack to generate the necessary fields and methods for
* storage and retrieval under the java.lang.Comparable interface as used throughout the language.
* The ordering of the keys is defined here as by the annotation order field: j,i, and l. We
* demonstrate method and field access and generate compareTo method and Externalizable interface
* implementation with SerialUID. We also show how to wrap a custom object to give Comparable
* functionality to any class. No modifications will affect the operation of the original class.
* The original class will be backed up as TestTooling1.bak before modification.
* {@link CompareAndSerialize} annotation to designate the class as toolable. The {@link ComparisonOrderField} and
* {@link ComparisonOrderMethod}. {@link com.neocoretechs.rocksack.ClassToolOld}
*/
@CompareAndSerialize
public class TestTooling1 implements Comparable<TestTooling1>, java.io.Externalizable {
	@ComparisonOrderField(order=2)
	private int i;
	@ComparisonOrderField(order=1)
	private String j;
	private ByteObject l = new ByteObject();
	@ComparisonOrderMethod(order=3)
	public ByteObject getL() {
		return l;
	}
	public void setL(ByteObject l) {
		this.l = l;
	}
	public TestTooling1(String key1, int key2) {
		j = key1;
		i = key2;	
	}
	static class ByteObject implements Comparable, java.io.Serializable {
		byte[] bytes = new byte[] {10,9,8,7,6,5,4,3,2,1};
		@Override
		public int compareTo(Object o) {
			ByteObject b = (ByteObject)o;
			for(int i = 0; i < b.bytes.length; i++) {
				if(bytes[i] > b.bytes[i])
					return 1;
				if(bytes[i] < b.bytes[i])
					return -1;
			}
			return 0;
		}
		
	}
	
	@Override
	public String toString() {
		return "Key1="+j+" key2="+i;
	}

    private static final long serialVersionUID = 1L;

    public TestTooling1() {}

    @Override
    public int compareTo(TestTooling1 o) {
        if (o == null) return 1;
        int c;
        c = java.util.Objects.compare(this.j, o.j, java.util.Comparator.nullsFirst(java.util.Comparator.naturalOrder()));
        if (c != 0) return c;
        c = Integer.compare(this.i, o.i);
        if (c != 0) return c;
        c = java.util.Objects.compare(this.getL(), o.getL(), java.util.Comparator.nullsFirst(java.util.Comparator.naturalOrder()));
        if (c != 0) return c;
        return 0;
    }

    @Override
    public void writeExternal(java.io.ObjectOutput out) throws java.io.IOException {
        out.writeInt(this.i);
        out.writeObject(this.j);
        out.writeObject(this.l);
    }

    @Override
    public void readExternal(java.io.ObjectInput in) throws java.io.IOException, ClassNotFoundException {
        this.i = in.readInt();
        this.j = (java.lang.String) in.readObject();
        this.l = (com.neocoretechs.rocksack.test.TestTooling1.ByteObject) in.readObject();
    }
}

