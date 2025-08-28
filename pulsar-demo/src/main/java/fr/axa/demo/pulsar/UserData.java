package fr.axa.demo.pulsar;

import java.util.Arrays;
import java.util.List;
import java.util.function.BiFunction;
import java.util.function.Function;

public record UserData (
	String id,
	String mail,
	String firstName,
	String lastName,
	String PhoneNumber
){

	@Override
	public String toString() {
		return """
			UserData
			 🔑 %s
			 🙍 %s %s
			 📧 %s
			 📞 %s
			""".formatted( id, firstName, lastName, mail, PhoneNumber );
	}
	
	public static UserData random() {
		Function<List<String>, String> rnd = lst -> {
			var size = lst.size();
			return lst.get( (int)(Math.random() * size) );
		};
		BiFunction<Integer, Integer, Integer> between = (min, max) -> (int) (Math.random() * (max-min) + min);
		
		// some common firstname, lastname and mail domain used as random data
		String firstname = rnd.apply(Arrays.asList("Pierre", "Paul", "Jacques", "Nicolas", "Sébastien", "Julien", "David"));
		String lastname = rnd.apply(Arrays.asList("Petit", "Dubois", "Durand", "Lefebvre", "Leroy", "Roux", "Morel", "Fournier"));
		String mailDomain = rnd.apply(Arrays.asList("gmail.com", "yahoo.com", "hotmail.com", "aol.com", "msn.com", "live.com", "ymail.com"));
		String mail = "%s.%s@%s".formatted(firstname, lastname, mailDomain).toLowerCase();
		
		return new UserData(
			"%06d".formatted( between.apply(0, 1_000_000) ),
			mail,
			firstname,
			lastname,
			"+33%d%08d".formatted( between.apply(1, 7), between.apply(0, 100_000_000) )
		);
	}
	
}